require "./cluster_helper"

private def request(op : String, path : String? = nil, value : TaskHive::Value = nil) : TaskHive::Wire::Request
  TaskHive::Wire::Request.new(op, path, value)
end

private def batch(*requests) : TaskHive::Wire::Request
  request("batch", value: requests.to_a.map(&.to_value.as(TaskHive::Value)))
end

describe "Accounting for memory" do
  it "ends where it began once everything is deleted" do
    {
      ->(e : TaskHive::Engine) { 20.times { e.list_push("s.items", ["x" * 100] of TaskHive::Value, left: false) } },
      ->(e : TaskHive::Engine) { e.set("s.blob", "x" * 5000); nil },
      ->(e : TaskHive::Engine) { 20.times { e.stream_add("s.events", "x" * 100) } },
      ->(e : TaskHive::Engine) { 20.times { e.merge("s", options(blob: "x" * 5000)) } },
      ->(e : TaskHive::Engine) { 20.times { |i| e.zset_add("s.z", [{i.to_i64.as(TaskHive::Value), 1.0}]) } },
    }.each do |grow|
      engine = TaskHive::Engine.new(shard_count: 1)
      before = engine.total_used_bytes
      10.times do
        engine.set("s", options(blob: "", items: [] of TaskHive::Value))
        grow.call(engine)
        engine.total_used_bytes.should be > before
        engine.delete("s")
      end
      engine.total_used_bytes.should eq before
      engine.shards[0].@slab.live_bytes.should eq 0
    end
  end

  it "doesn't apply writes that it rejects for lack of memory" do
    engine = TaskHive::Engine.new(shard_count: 1, max_memory_bytes: 2_000_i64)
    dispatcher = TaskHive::Commands::Dispatcher.new(engine)
    Array.new(10) { |i| dispatcher.execute(request("set", "k#{i}", "x" * 1000)) }.last.as(TaskHive::ClientError).code.should eq "OOM"
    engine.total_used_bytes.should be < 4_000
    kept = engine.children
    dispatcher.execute(request("set", "other", "x" * 1000)).should be_a(TaskHive::ClientError)
    engine.children.should eq kept
  end

  it "doesn't evict what no longer has a TTL under volatile-ttl" do
    engine = TaskHive::Engine.new(shard_count: 1, max_memory_bytes: 2_000_i64, eviction_policy: TaskHive::EvictionPolicy::VolatileTTL)
    dispatcher = TaskHive::Commands::Dispatcher.new(engine)
    engine.set("keep", "important", expires_at: Time.utc + 1.hour)
    engine.persist("keep")
    engine.set("drop", "x" * 1000, expires_at: Time.utc + 1.hour)
    dispatcher.execute(request("set", "big", "x" * 1200))
    engine.get("keep").should eq "important"
    engine.exists?("drop").should be_false
  end
end

describe "Expiry" do
  it "sweeps what was touched or changed after its TTL was set" do
    now = Time.utc
    engine = TaskHive::Engine.new(shard_count: 1)
    before = engine.total_used_bytes
    100.times do |i|
      engine.set("idle#{i}", "x", idle_ttl_ms: 10_000_i64, now: now)
      engine.get("idle#{i}", now: now + 5.seconds)
      engine.set("count#{i}", 0_i64, expires_at: now + 14.seconds, now: now)
      engine.incr_by("count#{i}", 1_i64, now: now)
    end
    engine.sweep_expired(now + 12.seconds, 1_000)
    engine.dbsize(now + 12.seconds).should eq 200
    engine.sweep_expired(now + 1.hour, 1_000)
    engine.total_used_bytes.should eq before
    engine.total_expiry_entries.should eq 0
  end
end

describe "Batches" do
  it "undo everything if one operation fails" do
    engine = TaskHive::Engine.new(shard_count: 1)
    dispatcher = TaskHive::Commands::Dispatcher.new(engine)
    engine.set("a", options(s: "text", n: 1_i64))
    before = engine.get("a")
    failed = dispatcher.execute(batch(request("set", "a.x", 1_i64), request("incr", "a.n"), request("del", "a.n"), request("incr", "a.s")))
    failed.as(TaskHive::ClientError).code.should eq "WRONGTYPE"
    engine.get("a").should eq before
  end

  it "are never seen half done" do
    engine = TaskHive::Engine.new(shard_count: 1)
    dispatcher = TaskHive::Commands::Dispatcher.new(engine)
    write = ->(n : Int64) { dispatcher.execute(batch(request("set", "a.first", n), request("set", "a.second", n), request("set", "a.third", n))) }
    write.call(0_i64)
    stopped = Atomic(Bool).new(false)
    torn = Channel(Int32).new
    readers = Fiber::ExecutionContext::Parallel.new("readers", 3)
    2.times do
      readers.spawn do
        count = 0
        until stopped.get
          seen = engine.get("a").as(Hash(String, TaskHive::Value))
          count += 1 if seen["first"] != seen["second"] || seen["first"] != seen["third"]
        end
        torn.send(count)
      end
    end
    2_000.times { |n| write.call(n.to_i64) }
    stopped.set(true)
    2.times { torn.receive.should eq 0 }
  end
end

describe "Versions" do
  it "of a parent change with its descendants" do
    engine = TaskHive::Engine.new
    engine.set("doc", options(a: 1_i64))
    version = engine.get_meta("doc").not_nil!["version"].as(Int64).to_u64
    engine.set("doc.a", 2_i64)
    engine.set("doc", options(a: 9_i64), if_version: version).should be_false
    engine.get("doc.a").should eq 2_i64
  end
end

describe "Shard depths" do
  it "can't be changed for a namespace in use" do
    engine = TaskHive::Engine.new(shard_count: 4)
    engine.set("s.k.v", 1_i64)
    expect_raises(TaskHive::Error) { engine.set_depth("s", 2) }
    engine.get("s.k.v").should eq 1_i64
    engine.set_depth("t", 2)
    engine.set("t.k.v", 1_i64)
    expect_raises(TaskHive::Error) { engine.remove_depth("t") }
  end
end

describe "Integers" do
  it "stay as they are when they would overflow" do
    engine = TaskHive::Engine.new
    engine.set("n", Int64::MAX.to_s)
    expect_raises(TaskHive::Error) { engine.incr_by("n", 1_i64) }
    engine.get("n").should eq Int64::MAX.to_s
  end
end
