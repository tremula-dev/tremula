require "./spec_helper"

describe "Tremula Server & Client (Binary CBOR Wire Protocol)" do
  engine = Tremula::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})
  server = Tremula::Server.new("127.0.0.1", 0, engine: engine, expiry_interval: 20.milliseconds)
  port = server.port.not_nil!

  before_all do
    spawn server.start
    Fiber.yield
  end

  after_all do
    server.close
  end

  it "handles structured operations over TCP with native Client" do
    client = Tremula::Client.new("127.0.0.1", port)
    begin
      hello = client.hello
      hello["server"].should eq "tremula"
      hello["encoding"].should eq "cbor"
      hello["slots"].should eq 4_i64

      client.ping.should eq "pong"

      # Store a complex session object in a single round-trip
      session = Hash(String, Tremula::Value){
        "user"  => Hash(String, Tremula::Value){"name" => "Stephen", "active" => true},
        "views" => 0_i64,
        "token" => Bytes[1, 2, 3, 4],
      }
      client.set("sessions.s100", session, ttl_s: 60_i64).should be_true

      # Surgical operations inside the session
      client.incr("sessions.s100.views").should eq 1_i64
      client.incr("sessions.s100.views", 4_i64).should eq 5_i64
      client.toggle("sessions.s100.user.active").should be_false
      client.get("sessions.s100.token").should eq Bytes[1, 2, 3, 4]

      # Verify routing metadata
      route = client.shard_route("sessions.s100.views")
      route["single_shard"].should eq true
      route["owner_key"].should eq "sessions.s100"

      # Verify pipelining preserves request ordering
      results = client.pipeline([
        Tremula::Wire::Request.new("incr", "sessions.s100.views"),
        Tremula::Wire::Request.new("get", "sessions.s100.user.name"),
        Tremula::Wire::Request.new("exists", "sessions.s100.views"),
      ])
      results.should eq [6_i64, "Stephen", true]

      # Verify typed errors propagate cleanly
      expect_raises(Tremula::ClientError, /WRONGTYPE/) do
        client.incr("sessions.s100.user.name")
      end

      # Deleting parent drops all descendants
      client.del("sessions.s100").should eq 1_i64
      client.get("sessions.s100.views").should be_nil
    ensure
      client.close
    end
  end

  it "buckets unknown operation names under 'unknown' in metrics" do
    client = Tremula::Client.new("127.0.0.1", port)
    begin
      32.times do |i|
        expect_raises(Tremula::ClientError) do
          client.call("bogus_op_#{i}_#{"x" * 200}")
        end
      end
      ops = client.metrics["ops"].as(Hash(String, Tremula::Value))
      ops.keys.none?(&.starts_with?("bogus_op_")).should be_true
      ops["unknown"].as(Int64).should be >= 16_i64
    ensure
      client.close
    end
  end

  it "raises if the listening socket closes unexpectedly while running" do
    ephemeral = Tremula::Server.new("127.0.0.1", 0)
    done = Channel(Exception?).new(1)
    spawn do
      ephemeral.start
      done.send(nil)
    rescue ex
      done.send(ex)
    end
    sleep 20.milliseconds
    ephemeral.@socket.close
    ex = done.receive
    ex.should_not be_nil
    ephemeral.close
  end
end
