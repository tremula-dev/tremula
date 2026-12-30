require "./cluster_helper"
require "weak_ref"

private def request(op : String, path : String? = nil, value : Tremula::Value = nil) : Tremula::Wire::Request
  Tremula::Wire::Request.new(op, path, value)
end

private def batch(*requests) : Tremula::Wire::Request
  request("batch", value: requests.to_a.map(&.to_value.as(Tremula::Value)))
end

lib LibGC
  fun enumerate_reachable_objects_inner = GC_enumerate_reachable_objects_inner(callback : (Void*, LibC::SizeT, Void*) ->, data : Void*)
end

# What is in use on the heap. The statistics of the collector count a page as used if anything on it is.
private def live_heap : Int64
  overwrite_stack
  2.times { GC.collect }
  total = 0_i64
  add = ->(_object : Void*, size : LibC::SizeT, sum : Void*) do
    # From half a page on, objects have pages of their own.
    sum.as(Int64*).value += size > 2048 ? (size.to_i64 + 4095) // 4096 * 4096 : size.to_i64
    nil
  end
  LibGC.enumerate_reachable_objects_inner(add, pointerof(total).as(Void*))
  total
end

# What earlier calls have left there would keep what they had used.
@[NoInline]
private def overwrite_stack : Nil
  unused = uninitialized UInt8[100_000]
  unused.to_slice.fill(0_u8)
end

# Fails if adding `count` keys isn't counted as about what they take.
private def compare_memory(name : String, count : Int32, evict : Bool = false, & : Tremula::Engine, String ->) : Tremula::Engine
  engine = if evict
             Tremula::Engine.new(shard_count: 16, max_memory_bytes: Int64::MAX, eviction_policy: Tremula::EvictionPolicy::AllKeysLRU)
           else
             Tremula::Engine.new(shard_count: 16)
           end
  before = live_heap
  count.times { |i| yield engine, "key#{i}" }
  actual = live_heap - before + engine.shards.sum { |shard| shard.@slab.live_bytes }
  ratio = engine.total_used_bytes / actual
  puts "#{name} #{ratio.round(2)}" if ENV["SHOW"]?
  fail "#{name}: counted #{engine.total_used_bytes // count} bytes each, but they take #{actual // count}" unless 0.75 < ratio < 1.35
  engine
end

describe "Accounting for memory" do
  it "ends where it began once everything is deleted" do
    {
      ->(e : Tremula::Engine) { 20.times { e.list_push("s.items", ["x" * 100] of Tremula::Value, left: false) } },
      ->(e : Tremula::Engine) { e.set("s.blob", "x" * 5000); nil },
      ->(e : Tremula::Engine) { 20.times { e.stream_add("s.events", "x" * 100) } },
      ->(e : Tremula::Engine) { 20.times { e.merge("s", options(blob: "x" * 5000)) } },
      ->(e : Tremula::Engine) { 20.times { |i| e.zset_add("s.z", [{i.to_i64.as(Tremula::Value), 1.0}]) } },
    }.each do |grow|
      engine = Tremula::Engine.new(shard_count: 1)
      before = engine.total_used_bytes
      10.times do
        engine.set("s", options(blob: "", items: [] of Tremula::Value))
        grow.call(engine)
        engine.total_used_bytes.should be > before
        engine.delete("s")
      end
      engine.total_used_bytes.should eq before
      engine.shards[0].@slab.live_bytes.should eq 0
    end
  end

  # The memory limit only protects the process if this is right.
  it "comes close to what the process takes" do
    numbers = Array(Tremula::Value).new(50) { |i| i.to_i64.as(Tremula::Value) }
    scores = numbers.map { |member| {member, 1.0} }
    fields = Hash(String, Tremula::Value).new
    20.times { |i| fields["field#{i}"] = i.to_i64 }
    later = Time.utc + 1.hour
    # Engines that go away meanwhile would distort it.
    engines = Array(Tremula::Engine).new

    engines << compare_memory("numbers", 20_000) { |engine, key| engine.set(key, 1_i64) }
    engines << compare_memory("short texts", 20_000) { |engine, key| engine.set(key, "0123456789abcdef") }
    engines << compare_memory("long texts", 10_000) { |engine, key| engine.set(key, "x" * (key.hash % 3000)) }
    engines << compare_memory("maps", 3_000) { |engine, key| engine.set(key, fields) }
    engines << compare_memory("lists", 2_000) { |engine, key| engine.set(key, numbers) }
    engines << compare_memory("sets", 2_000) { |engine, key| engine.set_add(key, numbers) }
    engines << compare_memory("sorted sets", 2_000) { |engine, key| engine.zset_add(key, scores) }
    engines << compare_memory("what expires", 10_000) { |engine, key| engine.set(key, 1_i64, expires_at: later) }
    engines << compare_memory("what can be evicted", 10_000, evict: true) { |engine, key| engine.set(key, 1_i64) }
    # What this leaves behind is only collected later.
    engines << compare_memory("streams", 1_000) { |engine, key| 200.times { engine.stream_add(key, "0123456789abcdef") } }
    engines.size.should eq 10
  end

  it "doesn't keep notes about what was deleted" do
    now = Time.utc
    engine = Tremula::Engine.new(shard_count: 1, max_memory_bytes: 100_000_000_i64, eviction_policy: Tremula::EvictionPolicy::AllKeysLRU)
    engine.set("stays", 1_i64, expires_at: now + 1.minute, now: now)
    5_000.times do |i|
      engine.set("k#{i}", 1_i64, expires_at: now + 1.hour, now: now)
      engine.delete("k#{i}")
    end
    engine.total_expiry_entries.should be < 200
    engine.total_used_bytes.should be < 100_000
    engine.sweep_expired(now + 2.minutes, 1_000)
    engine.exists?("stays", now: now + 2.minutes).should be_false
    engine.dbsize(now + 2.minutes).should eq 0
  end

  it "finds what can be evicted behind notes about what was deleted" do
    now = Time.utc
    [Tremula::EvictionPolicy::AllKeysLRU, Tremula::EvictionPolicy::VolatileTTL].each do |policy|
      engine = Tremula::Engine.new(shard_count: 1, max_memory_bytes: 100_000_000_i64, eviction_policy: policy)
      engine.set("lasting", 1_i64, now: now) if policy.volatile_ttl?
      1_000.times { |i| engine.set("gone#{i}", 1_i64, expires_at: now + 1.minute, now: now) }
      500.times { |i| engine.set("k#{i}", 1_i64, expires_at: now + 1.hour, now: now) }
      1_000.times { |i| engine.delete("gone#{i}") }
      found = engine.shards[0].victims(100, now).map { |path| Tremula::Paths.join(path) }
      found.uniq.size.should eq 100
      found.all?(&.starts_with?("k")).should be_true
      found.should contain "k0"
      # What has expired is left for the sweep.
      engine.shards[0].victims(100, now + 2.hours).should be_empty
      engine.sweep_expired(now + 2.hours, 10_000)
      engine.dbsize(now + 2.hours).should eq(policy.volatile_ttl? ? 1 : 0)
    end
  end

  it "doesn't apply writes that it rejects for lack of memory" do
    engine = Tremula::Engine.new(shard_count: 1, max_memory_bytes: 2_000_i64)
    dispatcher = Tremula::Commands::Dispatcher.new(engine)
    Array.new(10) { |i| dispatcher.execute(request("set", "k#{i}", "x" * 1000)) }.last.as(Tremula::ClientError).code.should eq "OOM"
    engine.total_used_bytes.should be < 4_000
    kept = engine.children
    dispatcher.execute(request("set", "other", "x" * 1000)).should be_a(Tremula::ClientError)
    engine.children.should eq kept
  end

  it "doesn't evict what no longer has a TTL under volatile-ttl" do
    engine = Tremula::Engine.new(shard_count: 1, max_memory_bytes: 2_000_i64, eviction_policy: Tremula::EvictionPolicy::VolatileTTL)
    dispatcher = Tremula::Commands::Dispatcher.new(engine)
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
    engine = Tremula::Engine.new(shard_count: 1)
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
    engine = Tremula::Engine.new(shard_count: 1)
    dispatcher = Tremula::Commands::Dispatcher.new(engine)
    engine.set("a", options(s: "text", n: 1_i64))
    before = engine.get("a")
    failed = dispatcher.execute(batch(request("set", "a.x", 1_i64), request("incr", "a.n"), request("del", "a.n"), request("incr", "a.s")))
    failed.as(Tremula::ClientError).code.should eq "WRONGTYPE"
    engine.get("a").should eq before
  end

  it "are never seen half done" do
    engine = Tremula::Engine.new(shard_count: 1)
    dispatcher = Tremula::Commands::Dispatcher.new(engine)
    write = ->(n : Int64) { dispatcher.execute(batch(request("set", "a.first", n), request("set", "a.second", n), request("set", "a.third", n))) }
    write.call(0_i64)
    stopped = Atomic(Bool).new(false)
    torn = Channel(Int32).new
    readers = Fiber::ExecutionContext::Parallel.new("readers", 3)
    2.times do
      readers.spawn do
        count = 0
        until stopped.get
          seen = engine.get("a").as(Hash(String, Tremula::Value))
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
    engine = Tremula::Engine.new
    engine.set("doc", options(a: 1_i64))
    version = engine.get_meta("doc").not_nil!["version"].as(Int64).to_u64
    engine.set("doc.a", 2_i64)
    engine.set("doc", options(a: 9_i64), if_version: version).should be_false
    engine.get("doc.a").should eq 2_i64
  end
end

describe "Shard depths" do
  it "can't be changed for a namespace in use" do
    engine = Tremula::Engine.new(shard_count: 4)
    engine.set("s.k.v", 1_i64)
    expect_raises(Tremula::Error) { engine.set_depth("s", 2) }
    engine.get("s.k.v").should eq 1_i64
    engine.set_depth("t", 2)
    engine.set("t.k.v", 1_i64)
    expect_raises(Tremula::Error) { engine.remove_depth("t") }
  end
end

describe "Integers" do
  it "stay as they are when they would overflow" do
    engine = Tremula::Engine.new
    engine.set("n", Int64::MAX.to_s)
    expect_raises(Tremula::Error) { engine.incr_by("n", 1_i64) }
    engine.get("n").should eq Int64::MAX.to_s
  end
end

describe "Shards that have been reset" do
  it "don't keep the data that they had" do
    shards = Array.new(20) { |i| Tremula::Shard.new(i) }
    roots = shards.map do |shard|
      shard.set(Tremula::Paths.parse("a.b"), "x" * 100)
      WeakRef.new(shard.@root).tap { shard.reset! }
    end
    GC.collect
    # Something that looks like the address of one can be anywhere on the stack.
    roots.count(&.value).should be <= 2
  end

  it "replaces an empty text or byte string, which has no memory of its own" do
    engine = Tremula::Engine.new(shard_count: 1)
    {"text", "0123456789" * 1_000}.each do |text|
      engine.set("a.x", "")
      engine.set("a.x", text)
      engine.get("a.x").should eq text
      engine.set("a.x", Bytes.empty)
      engine.bit_set("a.x", 0_i64, 1_i64)
      engine.get("a.x").should eq Bytes[128]
    end
  end
end
