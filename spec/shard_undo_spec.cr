require "spec"
require "./objects/random_writes"

private alias Request = Tremula::Wire::Request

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
    [version, tree] of Tremula::Value
  end

  # The number of writes isn't part of what `as_before` shows.
  def data : Tremula::Value
    @shard.dump.as(Array(Tremula::Value))[2]
  end

  def memory : Int64
    @shard.used_bytes
  end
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
