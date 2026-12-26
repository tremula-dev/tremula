require "spec"
require "../src/tremula/commands/dispatcher"

private alias R = Tremula::Wire::Request

private class Recorder < Tremula::Shard::Journal
  getter entries = Array({R, Time}).new
  property shard : Tremula::Shard
  property dispatcher : Tremula::Commands::Dispatcher

  def initialize(@shard, @dispatcher)
  end

  def touched(path : String, now : Time) : Nil
    run(R.new("touch", path), now)
  end

  def run(request : R, now : Time) : Tremula::Commands::Response
    @shard.record(now) do |time|
      result = @dispatcher.execute(request, now: time)
      @entries << {request, time} if @shard.dirty?
      result
    end
  end
end

private def opts(**pairs) : Hash(String, Tremula::Value)
  hash = Hash(String, Tremula::Value).new
  pairs.each { |key, value| hash[key.to_s] = value.as(Tremula::Value) }
  hash
end

private def list(*items) : Array(Tremula::Value)
  items.map(&.as(Tremula::Value)).to_a
end

# A write of a random kind to one of a few paths, so that types and expiries collide.
private def random_write(rng : Random) : R
  path = ["s.a", "s.b", "s.a.x", "s.a.y", "s.b.z.w", "s.c", "s.c[0]", "s.c[1].k", "s"].sample(rng)
  n = rng.rand(5).to_i64
  text = "text-#{rng.rand(100)}" * rng.rand(1..20)
  case rng.rand(34)
  when 0, 1   then R.new("set", path, text)
  when 2      then R.new("set", path, n, opts(ttl_ms: rng.rand(1..60).to_i64))
  when 3      then R.new("set", path, Hash(String, Tremula::Value){"x" => n, "y" => text, "l" => list(n, text)}, opts(idle_ttl_ms: rng.rand(20..90).to_i64))
  when 4      then R.new("set", path, text, opts(nx: true))
  when 5      then R.new("set", path, n.to_s, opts(xx: true, keep_ttl: true))
  when 6      then R.new("merge", path, Hash(String, Tremula::Value){"x" => Hash(String, Tremula::Value){"q" => text}, "m" => n})
  when 7, 8   then R.new("del", path)
  when 9, 10  then R.new("incr", path, n)
  when 11     then R.new("incr_float", path, 0.5)
  when 12     then R.new("toggle", path)
  when 13     then R.new("expire", path, opts: opts(ttl_ms: rng.rand(0..50).to_i64))
  when 14     then R.new("expire", path, opts: opts(idle_ttl_ms: rng.rand(20..90).to_i64))
  when 15     then R.new("persist", path)
  when 16     then R.new("lease.acquire", path, "me", opts(ttl_ms: 30_i64))
  when 17     then R.new("list.push", path, list(n, text), opts(left: rng.next_bool))
  when 18     then R.new("list.pop", path, opts: opts(left: rng.next_bool))
  when 19     then R.new("set.add", path, list(n, text))
  when 20     then R.new("set.rem", path, list(n, n + 1))
  when 21, 22 then R.new("stream.add", path, text, opts(max_len: 5_i64, max_age_ms: 40_i64))
  when 23     then R.new("stream.group.create", path, opts: opts(group: "g", start: "0"))
  when 24     then R.new("stream.group.read", path, opts: opts(group: "g", consumer: "c", count: 2_i64))
  when 25     then R.new("zset.add", path, list([n.as(Tremula::Value), 1.5.as(Tremula::Value)].as(Tremula::Value), [text.as(Tremula::Value), 0.5.as(Tremula::Value)].as(Tremula::Value)))
  when 26     then R.new("zset.incr", path, n, opts(delta: 0.25))
  when 27     then R.new("zset.pop_min", path)
  when 28     then R.new("bloom.add", path, list(text), opts(capacity: 10_i64))
  when 29     then R.new("hll.add", path, list(text, n))
  when 30     then R.new("ts.add", path, 1.5, opts(max_len: 4_i64))
  when 31     then R.new("bit.set", path, 1_i64, opts(offset: n * 9))
  when 32     then R.new("flush")
  else
    writes = Array(Tremula::Value).new(rng.rand(1..4)) do
      nested = random_write(rng)
      while nested.op.in?("batch", "flush")
        nested = random_write(rng)
      end
      nested.to_value.as(Tremula::Value)
    end
    R.new("batch", value: writes)
  end
end

private def pinned_dispatcher(engine : Tremula::Engine) : Tremula::Commands::Dispatcher
  Tremula::Commands::Dispatcher.new(engine.pinned(0), manage_memory: false)
end

# The state without what has expired, and without the order that maps are stored in.
private def visible(raw : Tremula::Value, now : Time) : Tremula::Value
  tag, version, expires_at, idle, payload = raw.as(Array(Tremula::Value))
  return nil if expires_at.is_a?(Time) && expires_at <= now
  shown = [] of Tremula::Value
  case tag
  when "map"
    children = payload.as(Hash(String, Tremula::Value))
    children.keys.sort!.each do |key|
      child = visible(children[key], now)
      shown << key << child unless child.nil?
    end
  when "list" then payload.as(Array(Tremula::Value)).each { |child| shown << visible(child, now) }
  when "set"  then payload.as(Set(Tremula::Value)).map(&.inspect).to_a.sort!.each { |member| shown << member }
  else             shown << payload
  end
  [tag, version, expires_at, idle, shown] of Tremula::Value
end

private def state(shard : Tremula::Shard, now : Time) : Tremula::Value
  version, _, tree = shard.dump.as(Array(Tremula::Value))
  [version, visible(tree, now)] of Tremula::Value
end

# What the accounting should be, computed from scratch.
private def actual_bytes(shard : Tremula::Shard) : Int64
  copy = Tremula::Shard.new(0)
  copy.load(shard.dump) { |_| Array(String).new }
  copy.used_bytes
end

describe Tremula::Shard do
  it "reaches the same state when its recorded writes are repeated elsewhere" do
    20.times do |seed|
      rng = Random.new(seed)
      engine = Tremula::Engine.new(shard_count: 1)
      primary = Recorder.new(engine.shards[0], pinned_dispatcher(engine))
      engine.shards[0].journal = primary
      replica = Tremula::Engine.new(shard_count: 1)
      follower = pinned_dispatcher(replica)
      now = Time.utc(2026, 1, 1)
      applied = 0
      failures = 0

      600.times do |step|
        now += rng.rand(6).milliseconds
        case rng.rand(10)
        when 0 then engine.get("s.a.x", now) rescue nil
        when 1 then engine.shards[0].record(now) { |time| engine.shards[0].sweep(time) }
        else
          time = Math.max(now, engine.shards[0].clock)
          before = state(engine.shards[0], time)
          version = engine.shards[0].version
          request = random_write(rng)
          result = primary.run(request, now)
          if result.is_a?(Tremula::ClientError)
            failures += 1
            raise "#{request} -> #{result.message}" unless engine.shards[0].version == version
          end
          state(engine.shards[0], time).should eq before unless engine.shards[0].dirty?
        end

        # Repeat a random number of entries, sometimes via a dump and load.
        rng.rand(4).times do
          break if applied == primary.entries.size
          request, time = primary.entries[applied]
          replica.shards[0].record(time) { |at| follower.execute(request, replaying: true, now: at) }
          applied += 1
        end
        if step % 97 == 0
          other = Tremula::Engine.new(shard_count: 1)
          bytes = Tremula::Wire::Codec.encode_value(replica.shards[0].dump)
          other.shards[0].load(Tremula::Wire::Codec.decode_value(bytes)) { |_| Array(String).new }
          replica = other
          follower = pinned_dispatcher(replica)
        end
        replica.shards[0].sweep(replica.shards[0].clock) if rng.rand(5) == 0
      end

      while applied < primary.entries.size
        request, time = primary.entries[applied]
        replica.shards[0].record(time) { |at| follower.execute(request, replaying: true, now: at) }
        applied += 1
      end

      failures.should be > 20
      state(replica.shards[0], now).should eq state(engine.shards[0], now)
      engine.shards[0].used_bytes.should eq actual_bytes(engine.shards[0])
      replica.shards[0].used_bytes.should eq actual_bytes(replica.shards[0])
    end
  end
end
