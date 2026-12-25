require "./spec_helper"

describe "TaskHive Server & Client (Binary CBOR Wire Protocol)" do
  engine = TaskHive::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})
  server = TaskHive::Server.new("127.0.0.1", 0, engine: engine, expiry_interval: 20.milliseconds)
  port = server.port.not_nil!

  before_all do
    spawn server.start
    Fiber.yield
  end

  after_all do
    server.close
  end

  it "handles structured operations over TCP with native Client" do
    client = TaskHive::Client.new("127.0.0.1", port)
    begin
      hello = client.hello
      hello["server"].should eq "taskhive"
      hello["encoding"].should eq "cbor"
      hello["slots"].should eq 4_i64

      client.ping.should eq "pong"

      # Store a complex session object in a single round-trip
      session = Hash(String, TaskHive::Value){
        "user"  => Hash(String, TaskHive::Value){"name" => "Stephen", "active" => true},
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
        TaskHive::Wire::Request.new("incr", "sessions.s100.views"),
        TaskHive::Wire::Request.new("get", "sessions.s100.user.name"),
        TaskHive::Wire::Request.new("exists", "sessions.s100.views"),
      ])
      results.should eq [6_i64, "Stephen", true]

      # Verify typed errors propagate cleanly
      expect_raises(TaskHive::ClientError, /WRONGTYPE/) do
        client.incr("sessions.s100.user.name")
      end

      # Deleting parent drops all descendants
      client.del("sessions.s100").should eq 1_i64
      client.get("sessions.s100.views").should be_nil
    ensure
      client.close
    end
  end
end
