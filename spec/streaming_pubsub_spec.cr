require "./spec_helper"

describe "TaskHive Live Streaming & Subtree Watch (FrameType::Push)" do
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

  it "replays history and pushes live stream entries + close events on parent delete" do
    client = TaskHive::Client.new("127.0.0.1", port)
    begin
      # Append one historical entry before following
      id1 = client.stream_add("sessions.s1.events", Hash(String, TaskHive::Value){"type" => "login"})

      # Follow from beginning ("0-0") on the SAME multiplexed client connection
      sub = client.stream_follow("sessions.s1.events", after: "0-0")

      # 1. Should receive replayed historical entry
      ev1 = sub.receive?(2.seconds).not_nil!.as(Hash(String, TaskHive::Value))
      ev1["kind"].should eq "stream"
      ev1["event"].should eq "entry"
      ev1["id"].should eq id1
      ev1["payload"].as(Hash(String, TaskHive::Value))["type"].should eq "login"

      # 2. Append live entry while following — client does NOT block!
      id2 = client.stream_add("sessions.s1.events", Hash(String, TaskHive::Value){"type" => "click", "x" => 10_i64})
      ev2 = sub.receive?(2.seconds).not_nil!.as(Hash(String, TaskHive::Value))
      ev2["event"].should eq "entry"
      ev2["id"].should eq id2
      ev2["payload"].as(Hash(String, TaskHive::Value))["x"].should eq 10_i64

      # 3. Deleting parent ownership node pushes a stream-closed event
      client.del("sessions.s1").should eq 1_i64
      ev3 = sub.receive?(2.seconds).not_nil!.as(Hash(String, TaskHive::Value))
      ev3["kind"].should eq "stream"
      ev3["event"].should eq "closed"
      ev3["reason"].should eq "del"

      client.unsubscribe(sub).should be_false # already ended by the server
    ensure
      client.close
    end
  end

  it "pushes live subtree watch notifications scoped to the watched prefix" do
    client = TaskHive::Client.new("127.0.0.1", port)
    begin
      watch = client.watch("sessions.s2")

      # Unrelated path should NOT trigger watch
      client.set("sessions.other.name", "ignored")

      # Mutations under sessions.s2 SHOULD trigger watch
      client.set("sessions.s2.user.name", "Bob")
      client.incr("sessions.s2.views")

      ev1 = watch.receive?(2.seconds).not_nil!.as(Hash(String, TaskHive::Value))
      ev1["kind"].should eq "watch"
      ev1["op"].should eq "set"
      ev1["path"].should eq "sessions.s2.user.name"
      ev1["value"].should eq "Bob"

      ev2 = watch.receive?(2.seconds).not_nil!.as(Hash(String, TaskHive::Value))
      ev2["kind"].should eq "watch"
      ev2["op"].should eq "incr"
      ev2["path"].should eq "sessions.s2.views"
      ev2["value"].should eq 1_i64

      client.unsubscribe(watch).should be_true
    ensure
      client.close
    end
  end
end
