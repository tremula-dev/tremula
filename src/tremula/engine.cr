require "pathological"
require "log"
require "./shard"
require "./shard_ext"
require "tremula/shard_router"
require "./path_cache"
require "./index"

module Tremula
  # The whole tree, divided into one shard per slot. Routes operations to the shard that
  # holds the ownership root of a path, and combines all shards for paths above that.
  class Engine
    Log = ::Log.for(self)

    getter router : ShardRouter
    getter shards : Array(Shard)
    getter budget : MemoryBudget
    getter path_cache : PathCache
    getter plan_cache : Pathological::PlanCache
    getter indexes : IndexManager

    # Decides which shards eviction may take from, and how, if not by simply deleting.
    property evictor : Evictor?

    abstract class Evictor
      # Returns false if nothing can be evicted from this shard at the moment.
      abstract def evict(shard : Shard, path : Shard::Path) : Bool
      abstract def evictable?(shard : Shard) : Bool
    end

    # The shards that operations above the ownership roots work on.
    @scatter : Array(Shard)
    # The shard that every path is taken to be in, whatever the router says.
    @pinned : Shard?

    def initialize(
      shard_count : Int32 = ShardRouter::DEFAULT_SLOTS,
      default_depth : Int32 = 1,
      depth_rules : Hash(String, Int32)? = nil,
      max_memory_bytes : Int64 = 0_i64,
      eviction_policy : EvictionPolicy = EvictionPolicy::NoEviction,
    )
      @router = ShardRouter.new(slot_count: shard_count, default_depth: default_depth, depth_rules: depth_rules)
      @budget = budget = MemoryBudget.new(max_memory_bytes, eviction_policy)
      @shards = Array(Shard).new(shard_count) { |id| Shard.new(id, budget) }
      @scatter = @shards
      @path_cache = PathCache.new
      @plan_cache = Pathological::PlanCache.new(Pathological::DecodeLimits.new(max_segments: Paths::MAX_SEGMENTS))
      @indexes = IndexManager.new
    end

    protected def initialize(engine : Engine, @scatter : Array(Shard), @pinned : Shard? = nil)
      @router = engine.router
      @shards = engine.shards
      @budget = engine.budget
      @path_cache = engine.path_cache
      @plan_cache = engine.plan_cache
      @indexes = engine.indexes
    end

    # The same data, but only slot `id`: every path is looked up there. Recorded writes
    # are repeated with this, so that they can't end up in another slot.
    def pinned(id : Int32) : Engine
      Engine.new(self, [@shards[id]], @shards[id])
    end

    # The same data, but operations above the ownership roots only use these slots.
    def only(slots : Enumerable(Int32)) : Engine
      Engine.new(self, slots.map { |slot| @shards[slot] }.to_a)
    end

    def parse_path(path : String) : Array(Pathological::PathSegment)
      @path_cache.parse(path)
    end

    def route(segments : Shard::Path) : RouteResult
      result = @router.route(segments, need_owner_key: @budget.track_access?)
      (shard = @pinned) ? RouteResult.new(shard.id, result.owner_key) : result
    end

    private def route_dotted(dp : DottedPath) : {Int32, Int32}?
      result = @router.route_dotted(dp) || return nil
      (shard = @pinned) ? {shard.id, result[1]} : result
    end

    # --- Routed Operations ---

    def get(path : String, now : Time = Time.utc) : Value
      if dp = DottedPath.try_parse(path)
        if r = route_dotted(dp)
          return @shards[r[0]].get_dotted(dp, r[1], now)
        end
      end

      get_segments(parse_path(path), now)
    end

    def get_segments(segments : Shard::Path, now : Time = Time.utc) : Value
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].get(segments, route.owner_key, now)
      else
        scatter_get(segments, now)
      end
    end

    def get_meta(path : String, now : Time = Time.utc) : Hash(String, Value)?
      shard, segments, owner_key = require_single_shard(path)
      shard.get_meta(segments, owner_key, now)
    end

    def set(
      path : String,
      value : Value,
      expires_at : Time? = nil,
      idle_ttl_ms : Int64? = nil,
      nx : Bool = false,
      xx : Bool = false,
      keep_ttl : Bool = false,
      if_version : UInt64? = nil,
      now : Time = Time.utc,
    ) : Bool
      if expires_at.nil? && idle_ttl_ms.nil? && !nx && !xx && !keep_ttl && if_version.nil?
        if dp = DottedPath.try_parse(path)
          if r = route_dotted(dp)
            return @shards[r[0]].set_dotted(dp, r[1], value, now)
          end
        end
      end

      set_segments(parse_path(path), value, expires_at: expires_at, idle_ttl_ms: idle_ttl_ms, nx: nx, xx: xx, keep_ttl: keep_ttl, if_version: if_version, now: now, fallback_path: path)
    end

    def set_segments(
      segments : Shard::Path,
      value : Value,
      expires_at : Time? = nil,
      idle_ttl_ms : Int64? = nil,
      nx : Bool = false,
      xx : Bool = false,
      keep_ttl : Bool = false,
      if_version : UInt64? = nil,
      now : Time = Time.utc,
      fallback_path : String? = nil,
    ) : Bool
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].set(
          segments, value,
          expires_at: expires_at, idle_ttl_ms: idle_ttl_ms,
          nx: nx, xx: xx, keep_ttl: keep_ttl, if_version: if_version,
          owner_key: route.owner_key, now: now
        )
      else
        # Writing an entire multi-shard namespace map (e.g. SET sessions {a: ..., b: ...})
        if value.is_a?(Hash(String, Value)) && !nx && !xx && if_version.nil?
          value.each do |k, v|
            child_segs = Array(Pathological::PathSegment).new(segments.size + 1)
            child_segs.concat(segments)
            child_segs << Pathological::KeySegment.new(k)
            set_segments(child_segs, v, expires_at: expires_at, idle_ttl_ms: idle_ttl_ms, keep_ttl: keep_ttl, now: now)
          end
          true
        else
          label = fallback_path || Pathological::Plan.from_segments(segments).to_s
          raise InvalidPathError.new("Path #{label.inspect} is shallower than its configured shard depth")
        end
      end
    end

    def merge(path : String, value : Value, expires_at : Time? = nil, now : Time = Time.utc) : Bool
      merge_segments(parse_path(path), value, expires_at: expires_at, now: now, fallback_path: path)
    end

    def merge_segments(segments : Shard::Path, value : Value, expires_at : Time? = nil, now : Time = Time.utc, fallback_path : String? = nil) : Bool
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].merge(segments, value, expires_at: expires_at, owner_key: route.owner_key, now: now)
      else
        if value.is_a?(Hash(String, Value))
          value.each do |k, v|
            child_segs = Array(Pathological::PathSegment).new(segments.size + 1)
            child_segs.concat(segments)
            child_segs << Pathological::KeySegment.new(k)
            merge_segments(child_segs, v, expires_at: expires_at, now: now)
          end
          true
        else
          label = fallback_path || Pathological::Plan.from_segments(segments).to_s
          raise InvalidPathError.new("Path #{label.inspect} is shallower than its configured shard depth")
        end
      end
    end

    def delete(path : String, now : Time = Time.utc) : Int64
      delete_segments(parse_path(path), now)
    end

    def delete_segments(segments : Shard::Path, now : Time = Time.utc) : Int64
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].delete(segments, now)
      else
        total = 0_i64
        @scatter.each do |shard|
          total += shard.delete(segments, now)
        end
        total > 0 ? 1_i64 : 0_i64
      end
    end

    def exists?(path : String, now : Time = Time.utc) : Bool
      exists_segments?(parse_path(path), now)
    end

    def exists_segments?(segments : Shard::Path, now : Time = Time.utc) : Bool
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].exists?(segments, now)
      else
        @scatter.any?(&.exists?(segments, now))
      end
    end

    def type_of(path : String, now : Time = Time.utc) : String?
      type_of_segments(parse_path(path), now)
    end

    def type_of_segments(segments : Shard::Path, now : Time = Time.utc) : String?
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].type_of(segments, now)
      else
        @scatter.each do |shard|
          if t = shard.type_of(segments, now)
            return t
          end
        end
        nil
      end
    end

    def children(path : String = ".", now : Time = Time.utc) : Array(String)
      segments = parse_path(path)
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].children(segments, now)
      else
        seen = Set(String).new
        @scatter.each do |shard|
          shard.children(segments, now).each { |k| seen << k }
        end
        seen.to_a.sort!
      end
    end

    def memory_usage(path : String, now : Time = Time.utc) : Int64?
      segments = parse_path(path)
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].memory_usage(segments, now)
      else
        total = 0_i64
        found = false
        @scatter.each do |shard|
          if bytes = shard.memory_usage(segments, now)
            total += bytes
            found = true
          end
        end
        found ? total : nil
      end
    end

    def expire(path : String, expires_at : Time, idle_ttl_ms : Int64? = nil, now : Time = Time.utc) : Bool
      segments = parse_path(path)
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].expire(segments, expires_at, idle_ttl_ms: idle_ttl_ms, now: now)
      else
        updated = false
        @scatter.each do |shard|
          updated = true if shard.expire(segments, expires_at, idle_ttl_ms: idle_ttl_ms, now: now)
        end
        updated
      end
    end

    def lease_acquire(path : String, ttl_ms : Int64, owner : String, now : Time = Time.utc) : Hash(String, Value)
      shard, segments, owner_key = require_single_shard(path)
      shard.lease_acquire(segments, ttl_ms, owner, owner_key, now)
    end

    def lease_renew(path : String, fence : UInt64, ttl_ms : Int64, now : Time = Time.utc) : Hash(String, Value)
      shard, segments, _ = require_single_shard(path)
      shard.lease_renew(segments, fence, ttl_ms, now)
    end

    def lease_release(path : String, fence : UInt64, now : Time = Time.utc) : Bool
      shard, segments, _ = require_single_shard(path)
      shard.lease_release(segments, fence, now)
    end

    def persist(path : String, now : Time = Time.utc) : Bool
      segments = parse_path(path)
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].persist(segments, now)
      else
        updated = false
        @scatter.each do |shard|
          updated = true if shard.persist(segments, now)
        end
        updated
      end
    end

    def pttl(path : String, now : Time = Time.utc) : Int64
      segments = parse_path(path)
      route = route(segments)

      if route.single_shard?
        @shards[route.shard_id.not_nil!].pttl(segments, now)
      else
        # Return minimum positive TTL across shards, or -1 if exists without TTL, or -2 if missing
        found = false
        min_ttl : Int64? = nil
        @scatter.each do |shard|
          t = shard.pttl(segments, now)
          next if t == -2_i64
          found = true
          if t >= 0
            min_ttl = min_ttl ? Math.min(min_ttl, t) : t
          end
        end
        return -2_i64 unless found
        min_ttl || -1_i64
      end
    end

    def incr_by(path : String, delta : Int64, now : Time = Time.utc) : Int64
      if dp = DottedPath.try_parse(path)
        if r = route_dotted(dp)
          return @shards[r[0]].incr_by_dotted(dp, r[1], delta, now)
        end
      end
      incr_by_segments(parse_path(path), delta, now)
    end

    def incr_by_segments(segments : Shard::Path, delta : Int64, now : Time = Time.utc) : Int64
      route = route(segments)
      unless route.single_shard?
        raise InvalidPathError.new("Path #{Pathological::Plan.from_segments(segments).to_s.inspect} is shallower than its configured shard depth")
      end
      @shards[route.shard_id.not_nil!].incr_by(segments, delta, route.owner_key, now)
    end

    def incr_by_float(path : String, delta : Float64, now : Time = Time.utc) : Float64
      shard, segments, owner_key = require_single_shard(path)
      shard.incr_by_float(segments, delta, owner_key, now)
    end

    def toggle(path : String, now : Time = Time.utc) : Bool
      shard, segments, owner_key = require_single_shard(path)
      shard.toggle(segments, owner_key, now)
    end

    def list_push(path : String, values : Array(Value), left : Bool, now : Time = Time.utc) : Int64
      shard, segments, owner_key = require_single_shard(path)
      shard.list_push(segments, values, left, owner_key, now)
    end

    def list_pop(path : String, left : Bool, now : Time = Time.utc) : Value
      shard, segments, _ = require_single_shard(path)
      shard.list_pop(segments, left, now)
    end

    def list_range(path : String, start_idx : Int64, stop_idx : Int64, now : Time = Time.utc) : Array(Value)
      shard, segments, _ = require_single_shard(path)
      shard.list_range(segments, start_idx, stop_idx, now)
    end

    def list_len(path : String, now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.list_len(segments, now)
    end

    def set_add(path : String, members : Array(Value), now : Time = Time.utc) : Int64
      shard, segments, owner_key = require_single_shard(path)
      shard.set_add(segments, members, owner_key, now)
    end

    def set_rem(path : String, members : Array(Value), now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.set_rem(segments, members, now)
    end

    def set_members(path : String, now : Time = Time.utc) : Set(Value)
      shard, segments, _ = require_single_shard(path)
      shard.set_members(segments, now)
    end

    def set_is_member?(path : String, member : Value, now : Time = Time.utc) : Bool
      shard, segments, _ = require_single_shard(path)
      shard.set_is_member?(segments, member, now)
    end

    def set_card(path : String, now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.set_card(segments, now)
    end

    def touch(path : String, now : Time = Time.utc) : Bool
      shard, segments, _ = require_single_shard(path)
      shard.touch(segments, now)
    end

    # --- Maintenance and statistics ---

    # Yields the path of everything that is freed.
    def sweep_expired(now : Time = Time.utc, max_batch_per_shard : Int32 = 500, & : String ->) : Int32
      @scatter.sum do |shard|
        shard.sweep(now, max_batch_per_shard) { |segments| yield Paths.join(segments) }
      end
    end

    def sweep_expired(now : Time = Time.utc, max_batch_per_shard : Int32 = 500) : Int32
      sweep_expired(now, max_batch_per_shard) { }
    end

    def flush! : Nil
      @scatter.each(&.flush!)
    end

    def total_used_bytes : Int64
      @budget.used
    end

    def total_expiry_entries : Int32
      @scatter.sum(&.expiry_heap_size)
    end

    def dbsize(now : Time = Time.utc) : Int64
      children(".", now).size.to_i64
    end

    # Changes how many leading keys below `prefix` form an ownership root. That decides
    # which slot data is in, so it is only possible while there is none.
    def set_depth(prefix : String, depth : Int32, now : Time = Time.utc) : Nil
      return if @router.rules[prefix]? == depth
      require_empty!(prefix, now)
      @router.set_depth(prefix, depth)
    end

    def remove_depth(prefix : String, now : Time = Time.utc) : Bool
      return false unless @router.rules.has_key?(prefix)
      require_empty!(prefix, now)
      @router.remove_depth(prefix)
    end

    def require_empty!(prefix : String, now : Time) : Nil
      segments = parse_path(prefix)
      if @shards.any?(&.exists?(segments, now))
        raise ClientError.new("ERR", "The shard depth can't be changed while there is data at #{prefix.inspect}")
      end
    end

    @evicted = Atomic(Int64).new(0_i64)

    # How many ownership roots were deleted because the memory was full.
    def evicted : Int64
      @evicted.get
    end

    # Counts what was evicted in another way than by `make_room` and `trim_memory`.
    def count_evicted(count : Int32) : Nil
      @evicted.add(count.to_i64)
    end

    # How many shards eviction compares to choose what to remove.
    EVICTION_CANDIDATES = 8

    # Evicts until the memory limit is met. Raises if that isn't possible. Must not be
    # called with a shard locked.
    def make_room(now : Time) : Nil
      return unless @budget.exceeded?
      raise OutOfMemoryError.new if @budget.policy.no_eviction?
      while @budget.exceeded?
        raise OutOfMemoryError.new unless evict_one(now)
      end
    end

    # Evicts as far as possible after a write.
    def trim_memory(now : Time) : Nil
      return if @budget.policy.no_eviction?
      while @budget.exceeded?
        break unless evict_one(now)
      end
    end

    private def evict_one(now : Time) : Bool
      evictor = @evictor
      # Comparing a few random shards approximates the best choice well enough.
      candidates = Array({Shard, Shard::Path, Time}).new(EVICTION_CANDIDATES)
      offset = Random.rand(@shards.size)
      @shards.size.times do |i|
        shard = @shards[(offset + i) % @shards.size]
        next if shard.used_bytes == 0 || (evictor && !evictor.evictable?(shard))
        if victim = shard.victim(now)
          candidates << {shard, victim[0], victim[1]}
          break if candidates.size == EVICTION_CANDIDATES
        end
      end

      candidates.sort_by!(&.[2])
      evicted = candidates.any? do |shard, path, _|
        next evictor.evict(shard, path) if evictor
        shard.delete(path, now) > 0
      end
      @evicted.add(1_i64) if evicted
      evicted
    end

    # The ownership roots in the tree of one shard.
    def owner_roots(root : Node) : Array(String)
      roots = Array(String).new
      collect_owner_roots(root, Array(String).new, roots)
      roots
    end

    private def collect_owner_roots(node : Node, prefix : Array(String), roots : Array(String)) : Nil
      node.map?.try &.each do |key, child|
        path = prefix + [key]
        if @router.owner_root?(path)
          roots << path.join('.')
        else
          collect_owner_roots(child, path, roots)
        end
      end
    end

    private def require_single_shard(path : String) : {Shard, Shard::Path, String?}
      segments = parse_path(path)
      route = route(segments)
      unless route.single_shard?
        raise InvalidPathError.new("Operation requires a path at or below its shard boundary: #{path.inspect}")
      end
      {@shards[route.shard_id.not_nil!], segments, route.owner_key}
    end

    private def scatter_get(segments : Array(Pathological::PathSegment), now : Time) : Value
      merged_map : Hash(String, Value)? = nil
      merged_list : Array(Value)? = nil
      scalar_hit : Value = nil
      found_any = false

      @scatter.each do |shard|
        val = shard.get(segments, nil, now)
        next if val.nil?
        found_any = true

        case val
        when Hash(String, Value)
          target = (merged_map ||= Hash(String, Value).new)
          deep_merge_values!(target, val)
        when Array(Value)
          target = (merged_list ||= Array(Value).new)
          target.concat(val)
        else
          scalar_hit = val
        end
      end

      return nil unless found_any
      return merged_map if merged_map
      return merged_list if merged_list
      scalar_hit
    end

    private def deep_merge_values!(target : Hash(String, Value), source : Hash(String, Value)) : Nil
      source.each do |k, v|
        if existing = target[k]?
          if existing.is_a?(Hash(String, Value)) && v.is_a?(Hash(String, Value))
            deep_merge_values!(existing, v)
          else
            target[k] = v
          end
        else
          target[k] = v
        end
      end
    end
  end
end
