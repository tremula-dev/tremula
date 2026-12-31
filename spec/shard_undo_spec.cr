require "spec"
require "./objects/exact"
require "./objects/random_writes"

private alias Request = Tremula::Wire::Request

# Where something is in the table of a map depends on this, and so does its order. The real one differs in each process,
# with which a seed wouldn't show the same again. Keys like `pa` and `pb` always collide.
private HASH_SEED = 0xcbf29ce484222325_u64 &+ (ENV["SEED"]?.try(&.to_u64) || 0_u64)

class Tremula::FlatMap(V)
  private def hash_bytes(bytes : Bytes) : UInt64
    first = bytes[0]?
    return first.to_u64 &* 5 | bytes[1].to_u64 << 32 if first && bytes.size == 2 && 'p'.ord <= first <= 'r'.ord
    hash = bytes.reduce(HASH_SEED) { |sum, byte| (sum ^ byte) &* 0x100000001b3_u64 }
    hash ^ (hash >> 32)
  end
end

class Tremula::Shard
  private class Undo
    # So that looking at a single object is tried with a few writes, too.
    private def few? : Bool
      @marks.size < 2
    end
  end

  def keys(name : String) : Array(String)
    @root.map?.try(&.[name]?).try(&.map?).try(&.keys) || Array(String).new
  end

  # All that somebody can find out about an object.
  def seen(object : Path, now : Time) : {Value, Bool, Time?}
    {object_node(object, now).try { |node| Storage::NodeCodec.encode(node) }, *expiry_within(object, nil, now)}
  end

  def alone?(object : Path) : Bool
    @undo.not_nil!.places(object.size) { }.try(&.separate?(object)) || false
  end

  # Everything at a depth, also what has expired.
  def everything(depth : Int32) : Array(Path)
    found = [{@root, Path.new}]
    depth.times do
      found = found.flat_map do |node, path|
        below = Array({Node, Path}).new
        node.map?.try(&.each { |key, child| below << {child, path + [Pathological::KeySegment.new(key).as(Pathological::PathSegment)]} })
        below
      end
    end
    found.map(&.[1])
  end
end

private class Tree
  getter engine = Tremula::Engine.new(shard_count: 1)
  getter dispatcher : Tremula::Commands::Dispatcher
  getter shard : Tremula::Shard

  def initialize
    @dispatcher = Tremula::Commands::Dispatcher.new(@engine)
    @shard = @engine.shards[0]
  end

  def execute(request : Request, now : Time) : Tremula::Commands::Response
    @dispatcher.execute(request, now: now)
  end

  # Everything except the time.
  def state : Tremula::Value
    version, _, tree = @shard.dump.as(Array(Tremula::Value))
    [version, in_order(tree)] of Tremula::Value
  end

  # Sets and maps are the same in any order, but clients see it.
  def in_order(value : Tremula::Value) : Tremula::Value
    items = Array(Tremula::Value).new
    case value
    when Set(Tremula::Value)          then value.each { |item| items << Exact.of(item) }
    when Array(Tremula::Value)        then value.each { |item| items << in_order(item) }
    when Hash(String, Tremula::Value) then value.each { |key, item| items << key << in_order(item) }
    else                                   return Exact.of(value)
    end
    items
  end

  # The number of writes isn't part of what `as_before` shows.
  def data : Tremula::Value
    in_order(@shard.dump.as(Array(Tremula::Value))[2])
  end

  def memory : Int64
    @shard.used_bytes
  end
end

private COLLECTIONS = {
  "list" => %w[list.push list.pop], "set" => %w[set.add set.rem], "zset" => %w[zset.add zset.rem zset.incr zset.pop_min],
  "pending" => %w[stream.group.read stream.group.ack], "stream" => %w[stream.add stream.group.create], "bloom" => %w[bloom.add],
  "hll" => %w[hll.add], "ts" => %w[ts.add], "bits" => %w[bit.set], "item" => %w[set del],
}

private def options(**pairs) : Hash(String, Tremula::Value)
  result = Hash(String, Tremula::Value).new
  pairs.each { |key, value| result[key.to_s] = value.is_a?(Int32) ? value.to_i64 : value }
  result
end

private def values_of(pairs) : Tremula::Value
  Tremula::ValueHelpers.coerce(pairs)
end

private def values(range, &) : Tremula::Value
  items = Array(Tremula::Value).new
  range.each { |i| items << yield(i) }
  items
end

# Something large of a kind.
private def fill(tree : Tree, name : String, size : Int32, now : Time) : Nil
  numbers = values(0...size, &.to_i64)
  requests = case name
             when "list", "item" then [Request.new("set", "a.#{name}", numbers)]
             when "set"          then [Request.new("set.add", "a.set", numbers)]
             when "zset"         then [Request.new("zset.add", "a.zset", values(0...size) { |i| [i.to_i64.as(Tremula::Value), i.to_i64.as(Tremula::Value)] })]
             when "bloom"        then [Request.new("bloom.add", "a.bloom", numbers, options(capacity: size * 2_i64))]
             when "hll"          then [Request.new("hll.add", "a.hll", numbers)]
             when "bits"         then [Request.new("bit.set", "a.bits", 1_i64, options(offset: size * 80_i64))]
             when "ts"           then Array.new(size) { |i| Request.new("ts.add", "a.ts", 1.5, options(timestamp_ms: i * 2_i64)) }
             else
               group = [Request.new("stream.group.create", "a.#{name}", nil, options(group: "g", start: "0"))]
               group.concat(Array.new(size) { |i| Request.new("stream.add", "a.#{name}", i.to_i64, options(id: "1-#{i + 1}")) })
               group << Request.new("stream.group.read", "a.#{name}", nil, options(group: "g", consumer: "c", count: size * 9_i64 // 10))
             end
  requests.each { |request| tree.execute(request, now).should_not be_a Tremula::ClientError }
end

private def any_write(name : String, random : Random, size : Int32) : Request
  path = "a.#{name}"
  number = random.rand(size * 2).to_i64
  case op = COLLECTIONS[name].sample(random)
  when "list.push"                                              then Request.new(op, path, values(0..random.rand(3), &.to_i64), options(left: random.next_bool))
  when "list.pop"                                               then Request.new(op, path, nil, options(left: random.next_bool))
  when "set.add", "set.rem", "bloom.add", "hll.add", "zset.rem" then Request.new(op, path, values(0..random.rand(3)) { |i| random.next_bool ? number + i : (number + i).to_f64 })
  when "zset.add"                                               then Request.new(op, path, values(0..random.rand(3)) { |i| [(number + i).as(Tremula::Value), 1_i64.as(Tremula::Value)] })
  when "zset.incr"                                              then Request.new(op, path, number, options(delta: 3.0))
  when "zset.pop_min"                                           then Request.new(op, path)
  when "stream.group.read"                                      then Request.new(op, path, nil, options(group: "g", consumer: "c", count: random.rand(1..4).to_i64))
  when "stream.group.ack"                                       then Request.new(op, path, values(0..random.rand(3)) { |i| "1-#{number + i}" }, options(group: "g"))
  when "stream.group.create"                                    then Request.new(op, path, nil, options(group: "h#{number}", start: "0"))
  when "stream.add"                                             then Request.new(op, path, number, random.rand(4) == 0 ? options(max_len: size.to_i64) : nil)
  when "ts.add"                                                 then Request.new(op, path, 2.5, options(timestamp_ms: number))
  when "bit.set"                                                then Request.new(op, path, random.rand(2).to_i64, options(offset: size * 80_i64 - 1_000 + random.rand(size > 300 ? 1_000 : 1_100)))
  when "set"                                                    then Request.new(op, "#{path}[#{number // 4}]", number)
  when "del"                                                    then Request.new(op, "#{path}[#{number // 4}]")
  else                                                               raise "no example of #{op}"
  end
end

private def allocated(& : ->) : UInt64
  before = GC.stats.total_bytes
  yield
  GC.stats.total_bytes - before
end

describe "Shard#attempt" do
  it "undoes and repeats every kind of write" do
    random = Random.new(7)
    writes = RandomWrites.new(random)
    tree, plain = Tree.new, Tree.new
    now = Time.utc(2030, 1, 1)
    worked = Hash(String, Int32).new(0)
    refused = 0

    12_000.times do |i|
      now += random.rand(20).milliseconds
      op = RandomWrites::OPS.sample(random)
      child = RandomWrites.child(op)
      path = child && random.rand(12) > 0 ? "a.#{child}" : {"a", "a.x", "a.x.y", "a.list[0]", "a.list[-1]", "b", "a.b.c", "a.stream", "a.zset"}.sample(random)
      fence = tree.shard.peek(tree.engine.parse_path("a.lease.fence"), now).as?(Int64) || 0_i64
      stream = tree.shard.peek(tree.engine.parse_path("a.stream"), now).as?(Hash(String, Tremula::Value))
      id = stream.try(&.["entries"]?).as?(Array(Tremula::Value)).try(&.first?).try(&.as(Hash(String, Tremula::Value))["id"].as(String)) || "1-0"
      requests = Array.new(random.rand(5) == 0 ? 4 : 1) { |n| n == 0 ? writes.request(op, path, fence, id) : writes.request("merge", "a", fence, id) }
      requests = [Request.new("flush")] if random.rand(400) == 0

      before, data, used = tree.state, tree.data, tree.memory
      keep = random.rand(3) > 0
      response = nil.as(Tremula::Commands::Response)
      tree.shard.record(now) do |time|
        tree.shard.attempt do
          requests.each { |request| response = tree.execute(request, time) }
          after = tree.data
          tree.shard.as_before { tree.data.should eq data }
          tree.data.should eq after
          tree.shard.as_before do
            tree.data.should eq data
            tree.shard.as_after { tree.data.should eq after }
            tree.data.should eq data
          end
          keep
        end
      end
      if keep
        plain.shard.record(now) { |time| requests.each { |request| plain.execute(request, time) } }
        worked[op] += 1 if tree.state != before && !response.is_a?(Tremula::ClientError)
      else
        refused += 1
        tree.state.should eq before
        tree.memory.should eq used
        tree.shard.dirty?.should be_false
      end
      tree.state.should eq plain.state
      tree.memory.should eq plain.memory
      if i % 50 == 0
        {tree, plain}.each { |each| each.shard.sweep(now) }
        tree.state.should eq plain.state
      end
    end
    refused.should be > 3_000
    # Memory outside of the heap isn't freed by itself.
    tree.shard.@slab.live_bytes.should eq plain.shard.@slab.live_bytes
    (RandomWrites::OPS - worked.keys).should be_empty
  end

  it "shows a single object as it was, whatever has happened to it and others" do
    random = Random.new(ENV["SEED"]?.try(&.to_i) || 13)
    writes = RandomWrites.new(random)
    tree = Tree.new
    now = Time.utc(2030, 1, 1)
    alone = Hash(Bool, Int32).new(0)
    differ = 0
    names = %w[a a.x a.y a.x.list a.x.set a.x.zset a.x.stream a.x.n a.x.lease a.y.b a.y.b.c a.y.bits a.list a.list[0] a.list[0].k a.hll b b.z b.z.n b.z.ts b.lease c]
    rare = %w[a b c a.x]
    3_000.times do |i|
      now += random.rand(20).milliseconds
      requests = Array.new(random.rand(2..12)) do
        op = {RandomWrites::OPS.sample(random), "merge", "set"}.sample(random)
        path = names.sample(random)
        path = names.sample(random) if rare.includes?(path) && random.next_bool
        child = RandomWrites.child(op)
        path = "#{path}.#{child}" if child && !path.ends_with?(child) && !path.ends_with?(']') && random.rand(4) > 0
        request = writes.request(op, path, tree.shard.version.to_i64)
        op == "merge" && random.next_bool ? Request.new("merge", path.partition('.')[0], values_of({"x" => {"n" => 1, "m" => {"b" => 2}}, "y" => {"b" => {"c" => i}}, "w#{i % 5}" => {"n" => 1}})) : request
      end
      requests << Request.new("flush") if random.rand(200) == 0
      before = {1, 2, 3}.map { |depth| tree.shard.everything(depth) }
      data = tree.data
      tree.shard.record(now) do |time|
        tree.shard.attempt do
          requests.each do |request|
            # Reading restarts idle expiries.
            tree.execute(Request.new("get", names.sample(random)), time) if random.rand(4) == 0
            tree.execute(request, time)
          end
          after = tree.data
          tree.shard.as_before { tree.data.should eq data }
          {1, 2, 3}.each do |depth|
            (before[depth - 1] | tree.shard.everything(depth)).shuffle(random).each do |object|
              alone[tree.shard.alone?(object)] += 1
              seen = tree.shard.as_before(object, time) { tree.shard.seen(object, time) }
              expected = tree.shard.as_before { tree.shard.seen(object, time) }
              {tree.in_order(seen[0]), seen[1], seen[2]}.should eq({tree.in_order(expected[0]), expected[1], expected[2]})
              differ += 1 unless expected == tree.shard.seen(object, time)
            end
          end
          tree.data.should eq after
          random.rand(3) > 0
        end
      end
      tree.shard.sweep(now) if i % 20 == 0
    end
    # Most of it doesn't have to be taken back as a whole.
    alone[true].should be > alone[false] * 2
    alone[false].should be > 1_000
    differ.should be > 5_000
  end

  it "leaves the fields of a map in their order, also if it once had more of them" do
    random = Random.new(ENV["SEED"]?.try(&.to_i) || 1)
    shard = Tremula::Engine.new(shard_count: 1).shards[0]
    now = Time.utc(2030, 1, 1)
    path = ->(key : String) { [Pathological::KeySegment.new("m"), Pathological::KeySegment.new(key)] of Pathological::PathSegment }
    keys = -> { shard.keys("m") }
    names = %w[pa pb pc pd qa qb qc ra rb rc]
    write = -> do
      key = names.sample(random)
      random.rand(5) < 3 ? shard.delete(path.call(key), now: now) : shard.set(path.call(key), random.rand(100).to_i64, now: now)
    end
    small = 0
    10_000.times do
      before = keys.call
      keep = random.next_bool
      shard.attempt do
        random.rand(1..6).times { write.call }
        after = keys.call
        shard.as_before { keys.call.should eq before }
        keys.call.should eq after
        keep
      end
      keys.call.should eq before unless keep
      small += 1 if before.size == 2
    end
    small.should be > 500
  end

  it "undoes only the inner one of two" do
    tree = Tree.new
    now = Time.utc(2030, 1, 1)
    tree.execute(Request.new("set", "a.x", "old"), now)
    tree.shard.attempt do
      tree.execute(Request.new("set", "a.x", "outer"), now)
      expect_raises(Exception, "no") do
        tree.shard.attempt do
          tree.execute(Request.new("del", "a"), now)
          raise "no"
        end
      end
      tree.engine.get("a.x", now).should eq "outer"
      tree.shard.as_before { tree.engine.get("a.x", now).should eq "old" }
      true
    end
    tree.engine.get("a.x", now).should eq "outer"
    tree.shard.version.should eq 2
  end

  it "undoes writes to large collections, too, several at a time" do
    random = Random.new(3)
    tree, plain = Tree.new, Tree.new
    now = Time.utc(2030, 1, 1)
    COLLECTIONS.each { |name, _| {tree, plain}.each { |each| fill(each, name, 300, now) } }
    500.times do |i|
      now += 1.millisecond
      requests = Array.new(random.rand(1..6)) { any_write(COLLECTIONS.keys.sample(random), random, 300) }
      before, used = tree.state, tree.memory
      keep = random.next_bool
      tree.shard.record(now) do |time|
        tree.shard.attempt do
          requests.each { |request| tree.execute(request, time) }
          after = tree.data
          tree.shard.as_before { [before.as(Array)[0], tree.data].should eq before } if i % 3 == 0
          tree.data.should eq after
          keep
        end
      end
      plain.shard.record(now) { |time| requests.each { |request| plain.execute(request, time) } } if keep
      tree.state.should eq(keep ? plain.state : before)
      tree.memory.should eq(keep ? plain.memory : used)
    end
    tree.shard.@slab.live_bytes.should eq plain.shard.@slab.live_bytes
  end

  it "leaves no reminders of what was undone or replaced" do
    tree = Tree.new
    now = Time.utc(2030, 1, 1)
    {true, false}.each do |keep|
      5_000.times do
        now += 1.millisecond
        tree.shard.record(now) { |time| tree.shard.attempt { tree.execute(Request.new("set", "a.x", "v", {"ttl_ms" => 86_400_000_i64.as(Tremula::Value)}), time); keep } }
      end
      tree.shard.expiry_heap_size.should be <= 128
    end
    # Several in one.
    tree.shard.attempt do
      5_000.times { |i| tree.execute(Request.new("set", "a.y", "v", {"ttl_ms" => (86_400_000_i64 + i).as(Tremula::Value)}), now) }
      true
    end
    tree.shard.expiry_heap_size.should be <= 130
    tree.engine.pttl("a.y", now).should eq 86_404_999
    tree.shard.sweep(now + 2.days).should eq 2
  end

  # A write to something large costs about as much memory as one to something small, and a batch about as much as its
  # writes without the possibility to undo them.
  COLLECTIONS.each_key do |name|
    it "costs the same however large a #{name} is" do
      now = Time.utc(2030, 1, 1)
      random = Random.new(5)
      small, large = {100, 60_000}.map do |size|
        tree = Tree.new
        fill(tree, name, size, now)
        requests = Array.new(200) { any_write(name, random, size) }
        # Growing is as rare as ever, but the first one may be due.
        2.times { requests.each { |request| tree.shard.attempt { tree.execute(request, now); false } } }
        single = allocated { requests.each { |request| tree.shard.attempt { tree.execute(request, now); false } } }
        batch = allocated { tree.shard.attempt { requests.each { |request| tree.execute(request, now) }; false } }
        {single, batch}
      end
      large[0].should be < small[0] * 2 + 200_000
      large[1].should be < small[1] * 2 + 2_000_000
    end
  end

  it "costs the same however much there is" do
    tree = Tree.new
    now = Time.utc(2030, 1, 1)
    100.times { |i| tree.execute(Request.new("set", "small.k#{i}", i.to_i64), now) }
    50_000.times { |i| tree.execute(Request.new("set", "large.k#{i}", i.to_i64), now) }
    allocated = {"small", "large"}.map do |name|
      before = GC.stats.total_bytes
      1_000.times { |i| tree.shard.attempt { tree.execute(Request.new("set", "#{name}.k#{i % 100}", -1_i64), now); false } }
      GC.stats.total_bytes - before
    end
    allocated[1].should be < allocated[0] * 2
  end
end
