require "file_utils"
require "./cluster_helper"

private def settings : TaskHive::Cluster::Settings
  settings = TaskHive::Cluster::Settings.new
  settings.slots = 8
  settings.depth_rules = {"sessions" => 2}
  settings.lease_ttl = 700.milliseconds
  settings.flush_interval = 20.milliseconds
  settings.poll_interval = 50.milliseconds
  settings
end

# Runs a server on the object store at `uri` until the block returns. `crash` ends it
# without giving it a chance to store anything else.
private def with_node(uri : String, crash : Bool = false, &)
  server = TaskHive::Server.new(port: 0, storage: TaskHive::Storage::ObjectStorage.open(uri), settings: settings, node_name: "only", workers: 2)
  spawn server.start
  begin
    eventually { server.cluster.not_nil!.ready? }
    client = TaskHive::Client.new("127.0.0.1", server.port.not_nil!)
    begin
      yield client, server
    ensure
      client.close
    end
  ensure
    crash ? server.abort : server.close
  end
end

private def with_directory(&)
  directory = File.tempname("taskhive", "spec")
  Dir.mkdir(directory)
  begin
    yield directory
  ensure
    FileUtils.rm_rf(directory)
  end
end

private def fill(client : TaskHive::Client) : Nil
  client.set("sessions.s1", options(user: options(name: "Alice"), raw: Bytes[1, 2]), ttl_ms: 600_000_i64)
  client.set("sessions.s1.short", "lived", ttl_ms: 300_i64)
  client.list_push("list", [1_i64, "two", true] of TaskHive::Value)
  client.set_add("set", ["a", "b"] of TaskHive::Value)
  client.stream_add("log", "hello")
  client.stream_group_create("log", "g", "0-0")
  client.zset_add("rank", "p1", 99.5)
  client.bloom_add("bloom", "secret")
  client.hll_add("hll", ["u1", "u2"] of TaskHive::Value)
  client.ts_add("ts", 42.5, 5000_i64)
  client.bit_set("bits", 9_i64, 1_i64)
  client.index_create("by_name", "sessions", "user.name")
  client.batch([TaskHive::Wire::Request.new("incr", "counter"), TaskHive::Wire::Request.new("incr", "counter")])
end

private def check(client : TaskHive::Client) : Nil
  client.get("sessions.s1.user.name").should eq "Alice"
  client.get("sessions.s1.raw").should eq Bytes[1, 2]
  client.pttl("sessions.s1").should be_close(590_000, 10_000)
  client.exists?("sessions.s1.short").should be_false
  client.list_range("list").should eq [1_i64, "two", true]
  client.set_members("set").should eq Set(TaskHive::Value){"a", "b"}
  client.stream_group_read("log", "g", "w").size.should eq 1
  client.zset_score("rank", "p1").should eq 99.5
  client.bloom_exists?("bloom", "secret").should be_true
  client.hll_count("hll").should eq 2
  client.ts_aggregate("ts", "sum", 1000_i64).should eq [[5000_i64, 42.5] of TaskHive::Value]
  client.bit_get("bits", 9_i64).should eq 1
  client.index_query("by_name", "Alice").should eq ["sessions.s1"]
  client.shard_rules["sessions"].should eq 2
  # Not applied twice.
  client.get("counter").should eq 2_i64
end

describe "A server with an object store" do
  {"its log" => false, "snapshots" => true}.each do |source, snapshots|
    it "restores every type, TTL, index, and rule from #{source}" do
      with_directory do |directory|
        uri = "file://#{directory}"
        with_node(uri) do |client|
          fill(client)
          client.save if snapshots
          sleep 300.milliseconds
        end
        with_node(uri) { |client| check(client) }
      end
    end
  end

  it "keeps what was confirmed as durable when it is killed" do
    with_directory do |directory|
      uri = "file://#{directory}"
      with_node(uri, crash: true) do |client|
        client.set("a", 1_i64)
        client.set("b", 2_i64, consistency: "durable")
      end
      with_node(uri, crash: true) do |client|
        client.get("b").should eq 2_i64
        client.incr("b", consistency: "durable").should eq 3
      end
      with_node(uri) { |client| client.get("b").should eq 3_i64 }
    end
  end

  it "goes on restarting an idle TTL on access" do
    with_directory do |directory|
      uri = "file://#{directory}"
      with_node(uri, &.set("sessions.idle", 1_i64, idle_ttl_ms: 1_500_i64))
      with_node(uri) do |client|
        5.times do
          client.get("sessions.idle").should eq 1_i64
          sleep 400.milliseconds
        end
        sleep 1.6.seconds
        client.exists?("sessions.idle").should be_false
      end
    end
  end

  it "never hands out a lease's fencing token again" do
    with_directory do |directory|
      uri = "file://#{directory}"
      fences = Array.new(3) do |round|
        fence = 0_i64
        with_node(uri) do |client|
          fence = client.lease_acquire("lock", 60_000_i64, "w#{round}")["fence"].as(Int64)
          client.lease_release("lock", fence).should be_true
          client.save if round == 1
        end
        fence
      end
      fences.should eq fences.uniq.sort!
    end
  end
end

describe TaskHive::Storage::ObjectStorage do
  it "can be opened by several nodes that start at the same time" do
    directory = File.tempname("taskhive", "store")
    begin
      results = Channel(Exception?).new
      50.times do |i|
        uri = "file://#{directory}/#{i}/a/b/c/d"
        8.times do
          TaskHive::Cluster::Background.start do
            TaskHive::Storage::ObjectStorage.open(uri)
            results.send(nil)
          rescue ex
            results.send(ex)
          end
        end
      end
      400.times { results.receive.should be_nil }
    ensure
      FileUtils.rm_rf(directory)
    end
  end

  it "stores files below the directory of a file URI" do
    with_directory do |directory|
      storage = TaskHive::Storage::ObjectStorage.open("file://#{directory}/new/one")
      storage.create("x/1", "one".to_slice).should be_true
      storage.create("x/1", "two".to_slice).should be_false
      storage.create("x/2", "two".to_slice).should be_true
      storage.get?("x/1").should eq "one".to_slice
      storage.get?("x/3").should be_nil
      storage.create("x/4", "head and body".to_slice, head: 4).should be_true
      # Also if it is longer than what is read first.
      {100, TaskHive::Storage::Envelope::SIZE + 1}.each { |size| storage.head?("x/4", size).should eq "head".to_slice }
      storage.head?("x/3", 100).should be_nil
      storage.list("x/").should eq ["x/1", "x/2", "x/4"]
      storage.delete(["x/1", "x/3", "x/4"])
      storage.list("").should eq ["x/2"]
      File.exists?("#{directory}/new/one/x/2").should be_true
    end
  end

  it "keeps prefixes of one store apart" do
    a, b = {"a", "b"}.map { |prefix| TaskHive::Storage::ObjectStorage.open("mem://prefix-spec/#{prefix}") }
    a.create("x", Bytes[1]).should be_true
    b.create("x", Bytes[2]).should be_true
    a.get?("x").should eq Bytes[1]
    b.list("").should eq ["x"]
  end

  it "rejects what it can't open" do
    ["", "/var/lib/taskhive", "file://", "ftp://host/x"].each do |uri|
      expect_raises(ArgumentError) { TaskHive::Storage::ObjectStorage.open(uri) }
    end
  end
end
