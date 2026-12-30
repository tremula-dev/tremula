require "../engine"
require "../engine_ext"
require "../engine_index"
require "../pubsub"
require "../metrics"
require "tremula/types"
require "tremula/errors"
require "tremula/version"
require "tremula/wire/codec"
require "tremula/wire/frame"
require "../fast_clock"
require "./batch"
require "../objects/change"

module Tremula
  module Commands
    alias Response = Value | ClientError

    # Executes structured Wire::Request operations against the multi-shard Engine
    # and publishes live notifications to the SubscriptionBroker.
    class Dispatcher
      MAX_BLOOM_CAPACITY = 100_000_000_i64

      getter engine : Engine
      getter broker : SubscriptionBroker

      # `manage_memory` is false if the caller takes care of eviction.
      def initialize(@engine : Engine, @broker : SubscriptionBroker = SubscriptionBroker.new, @manage_memory : Bool = true)
      end

      # Announces changes to subscribers, through `events` if given, unless `replaying`.
      def execute(request : Wire::Request, replaying : Bool = false, now : Time = FastClock.now, events : Array(Proc(Nil))? = nil) : Response
        op = request.op
        grows = @manage_memory && !replaying && events.nil? && @engine.budget.limit > 0 && Schema.grows?(request)
        @engine.make_room(now) if grows
        opts = request.opts
        mutated = false
        notify_path : String? = nil
        notify_op : String? = nil
        notify_value : Value = nil
        stream_entry_event : {String, Data::StreamEntry}? = nil

        result : Response = case op
        # --- Meta / Admin ---
        when "ping"
          request.value.nil? ? "pong" : request.value
        when "hello"
          handle_hello
        when "info"
          build_info(now)
        when "dbsize"
          @engine.dbsize(now)
        when "flush"
          @engine.flush!
          mutated = true
          notify_path = "."
          notify_op = "flush"
          true
        when "save"
          raise ClientError.new("ERR", "There is no object store to save to")
          # --- Tree / Document ---
        when "get"
          if segs = request.resolved_segments
            @engine.get_segments(segs, now)
          else
            path = require_path(request)
            @engine.get(path, now)
          end
        when "get_meta"
          path = require_path(request)
          @engine.get_meta(path, now)
        when "set"
          path = require_path(request)
          val = request.value
          raise ClientError.new("ERR", "set requires a non-nil value") if val.nil?

          expires_at = extract_expiry(opts, now)
          idle_ttl_ms = opt_int64(opts, "idle_ttl_ms")
          nx = opt_bool(opts, "nx")
          xx = opt_bool(opts, "xx")
          keep_ttl = opt_bool(opts, "keep_ttl")
          if_version = opt_int64(opts, "if_version").try(&.to_u64)

          ok = if segs = request.resolved_segments
                 @engine.set_segments(segs, val, expires_at: expires_at, idle_ttl_ms: idle_ttl_ms, nx: nx, xx: xx, keep_ttl: keep_ttl, if_version: if_version, now: now, fallback_path: path)
               else
                 @engine.set(path, val, expires_at: expires_at, idle_ttl_ms: idle_ttl_ms, nx: nx, xx: xx, keep_ttl: keep_ttl, if_version: if_version, now: now)
               end
          if ok
            mutated = true
            notify_path = path
            notify_op = "set"
            notify_value = val
          end
          ok
        when "batch"
          batch_events = Array(Proc(Nil)).new
          res = BatchExecutor.execute(self, request, now, batch_events)
          if events
            events.concat(batch_events)
          elsif !replaying
            batch_events.each(&.call)
          end
          res
        when "merge"
          path = require_path(request)
          val = request.value
          raise ClientError.new("ERR", "merge requires a non-nil value") if val.nil?

          expires_at = extract_expiry(opts, now)
          ok = if segs = request.resolved_segments
                 @engine.merge_segments(segs, val, expires_at: expires_at, now: now, fallback_path: path)
               else
                 @engine.merge(path, val, expires_at: expires_at, now: now)
               end
          if ok
            mutated = true
            notify_path = path
            notify_op = "merge"
            notify_value = val
          end
          ok
        when "del"
          path = require_path(request)
          deleted = if segs = request.resolved_segments
                      @engine.delete_segments(segs, now)
                    else
                      @engine.delete(path, now)
                    end
          if deleted > 0
            mutated = true
            notify_path = path
            notify_op = "del"
          end
          deleted
        when "exists"
          if segs = request.resolved_segments
            @engine.exists_segments?(segs, now)
          else
            path = require_path(request)
            @engine.exists?(path, now)
          end
        when "type"
          if segs = request.resolved_segments
            @engine.type_of_segments(segs, now) || "none"
          else
            path = require_path(request)
            @engine.type_of(path, now) || "none"
          end
        when "children"
          path = request.path || "."
          @engine.children(path, now).map(&.as(Value))
        when "memory.usage"
          path = require_path(request)
          @engine.memory_usage(path, now)
        when "memory.stats"
          stats = Hash(String, Value).new
          stats["used_bytes"] = @engine.total_used_bytes
          stats["expiry_entries"] = @engine.total_expiry_entries.to_i64
          stats
        when "memory.top"
          limit = (opt_int64(opts, "limit") || 10_i64).to_i32
          MetricsCollector.memory_top(@engine, limit, now)

          # --- Numeric / Boolean ---
        when "incr"
          path = require_path(request)
          delta = optional_int(request) || 1_i64
          val = if segs = request.resolved_segments
                  @engine.incr_by_segments(segs, delta, now)
                else
                  @engine.incr_by(path, delta, now)
                end
          mutated = true
          notify_path = path
          notify_op = "incr"
          notify_value = val
          val
        when "decr"
          path = require_path(request)
          delta = optional_int(request) || 1_i64
          val = if segs = request.resolved_segments
                  @engine.incr_by_segments(segs, -delta, now)
                else
                  @engine.incr_by(path, -delta, now)
                end
          mutated = true
          notify_path = path
          notify_op = "decr"
          notify_value = val
          val
        when "incr_float"
          path = require_path(request)
          delta = ValueHelpers.as_float64(request.value) || raise bad_value(request, "a number")
          val = @engine.incr_by_float(path, delta, now)
          mutated = true
          notify_path = path
          notify_op = "incr_float"
          notify_value = val
          val
        when "toggle"
          path = require_path(request)
          val = @engine.toggle(path, now)
          mutated = true
          notify_path = path
          notify_op = "toggle"
          notify_value = val
          val

          # --- Expiration (Cascading) ---
        when "expire"
          path = require_path(request)
          idle_ttl_ms = opt_int64(opts, "idle_ttl_ms")
          if idle = idle_ttl_ms
            raise ClientError.new("BADREQUEST", "idle_ttl_ms must be between 1 and #{Shard::MAX_TTL_MS}") unless 1 <= idle <= Shard::MAX_TTL_MS
          end
          expires_at = extract_expiry(opts, now) || begin
            if idle_ttl_ms
              now + idle_ttl_ms.milliseconds
            else
              raise ClientError.new("BADREQUEST", "expire requires ttl_ms, idle_ttl_ms, or expires_at")
            end
          end
          ok = @engine.expire(path, expires_at, idle_ttl_ms: idle_ttl_ms, now: now)
          if ok
            mutated = true
            notify_path = path
            notify_op = "expire"
          end
          ok
        when "touch"
          @engine.touch(require_path(request), now)
        when "sweep"
          # Only recorded by primaries, so that replicas free the same nodes.
          @engine.sweep_expired(now, Int32::MAX).to_i64
        when Objects::APPLY
          # Only recorded by primaries as well. The class isn't needed any more.
          object = require_path(request)
          route = @engine.route(@engine.parse_path(object))
          owner = @engine.shards[route.slot || raise InvalidPathError.new("#{object} is above the ownership roots")]
          answer, changes, expired = Objects.apply(@engine, owner, request, now)
          owner.accessed(route.owner_key, now)
          if events
            Objects.announce(@engine, nil, object, changes, expired, now)
            events << -> { Objects.publish(@broker, object, changes, expired) }
          else
            Objects.announce(@engine, replaying ? nil : @broker, object, changes, expired, now)
          end
          answer
        when "call"
          raise ClientError.new("NOCLASS", "Objects need a server with --store and --object-class")
          # --- Leases with Fencing Tokens ---
        when "lease.acquire"
          path = require_path(request)
          ttl_ms = opt_int64(opts, "ttl_ms") || raise ClientError.new("ERR", "lease.acquire requires opts.ttl_ms")
          owner = request.value.as?(String) || raise bad_value(request, "the owner as text")
          res = @engine.lease_acquire(path, ttl_ms, owner, now)
          if res["acquired"]? == true
            mutated = true
            notify_path = path
            notify_op = "lease.acquire"
          end
          res
        when "lease.renew"
          path = require_path(request)
          fence = required_int(request).to_u64
          ttl_ms = opt_int64(opts, "ttl_ms") || raise ClientError.new("ERR", "lease.renew requires opts.ttl_ms")
          res = @engine.lease_renew(path, fence, ttl_ms, now)
          mutated = true if res["renewed"]? == true
          res
        when "lease.release"
          path = require_path(request)
          fence = required_int(request).to_u64
          ok = @engine.lease_release(path, fence, now)
          if ok
            mutated = true
            notify_path = path
            notify_op = "del"
          end
          ok
        when "persist"
          path = require_path(request)
          ok = @engine.persist(path, now)
          mutated = true if ok
          ok
        when "pttl"
          path = require_path(request)
          @engine.pttl(path, now)

          # --- List ---
        when "list.push"
          path = require_path(request)
          values = required_array(request)
          left = opt_bool(opts, "left")
          val = @engine.list_push(path, values, left: left, now: now)
          mutated = true
          notify_path = path
          notify_op = "list.push"
          val
        when "list.pop"
          path = require_path(request)
          left = opt_bool(opts, "left")
          val = @engine.list_pop(path, left: left, now: now)
          if !val.nil?
            mutated = true
            notify_path = path
            notify_op = "list.pop"
          end
          val
        when "list.range"
          path = require_path(request)
          start_idx = opt_int64(opts, "start") || 0_i64
          stop_idx = opt_int64(opts, "stop") || -1_i64
          @engine.list_range(path, start_idx, stop_idx, now)
        when "list.len"
          path = require_path(request)
          @engine.list_len(path, now)

          # --- Set ---
        when "set.add"
          path = require_path(request)
          members = required_array(request)
          val = @engine.set_add(path, members, now)
          if val > 0
            mutated = true
            notify_path = path
            notify_op = "set.add"
          end
          val
        when "set.rem"
          path = require_path(request)
          members = required_array(request)
          val = @engine.set_rem(path, members, now)
          if val > 0
            mutated = true
            notify_path = path
            notify_op = "set.rem"
          end
          val
        when "set.members"
          path = require_path(request)
          @engine.set_members(path, now)
        when "set.is_member"
          path = require_path(request)
          raise ClientError.new("ERR", "set.is_member requires a value") if request.value.nil?
          @engine.set_is_member?(path, request.value, now)
        when "set.card"
          path = require_path(request)
          @engine.set_card(path, now)

          # --- Streams ---
        when "stream.add"
          path = require_path(request)
          id = opt_string(opts, "id").try { |s| Data::StreamId.parse(s) }
          max_len = opt_int64(opts, "max_len")
          max_age_ms = opt_int64(opts, "max_age_ms")
          entry = @engine.stream_add(path, request.value, id: id, max_len: max_len, max_age_ms: max_age_ms, now: now)
          mutated = true
          stream_entry_event = {path, entry}
          notify_path = path
          notify_op = "stream.add"
          notify_value = entry.to_value
          entry.id.to_s
        when "stream.range"
          path = require_path(request)
          start_id = opt_string(opts, "start").try { |s| Data::StreamId.parse(s) } || Data::StreamId::MIN
          end_id = opt_string(opts, "end").try { |s| Data::StreamId.parse(s) } || Data::StreamId::MAX
          count = opt_int64(opts, "count").try(&.to_i32)
          @engine.stream_range(path, start_id, end_id, count, now).map { |e| e.to_value.as(Value) }
        when "stream.len"
          path = require_path(request)
          @engine.stream_len(path, now)
        when "stream.trim"
          path = require_path(request)
          removed = @engine.stream_trim(path, opt_int64(opts, "max_len"), opt_int64(opts, "max_age_ms"), now)
          mutated = true if removed > 0
          removed
        when "stream.group.create"
          path = require_path(request)
          group = opt_string(opts, "group") || raise ClientError.new("ERR", "stream.group.create requires 'group'")
          start_from = opt_string(opts, "start") || "$"
          mkstream = if opts && opts.has_key?("mkstream")
                       ValueHelpers.as_bool(opts["mkstream"]?) == true
                     else
                       true
                     end
          ok = @engine.stream_group_create(path, group, start_from, mkstream, now)
          mutated = true if ok
          ok
        when "stream.group.read"
          path = require_path(request)
          group = opt_string(opts, "group") || raise ClientError.new("ERR", "stream.group.read requires 'group'")
          consumer = opt_string(opts, "consumer") || raise ClientError.new("ERR", "stream.group.read requires 'consumer'")
          count = (opt_int64(opts, "count") || 10_i64).to_i32
          entries = @engine.stream_group_read(path, group, consumer, count, now)
          mutated = true unless entries.empty?
          entries.map { |e| e.to_value.as(Value) }
        when "stream.group.ack"
          path = require_path(request)
          group = opt_string(opts, "group") || raise ClientError.new("ERR", "stream.group.ack requires 'group'")
          raw_ids = required_array(request)
          ids = raw_ids.map { |v| Data::StreamId.parse(v.as?(String) || raise ClientError.new("ERR", "Stream IDs must be strings")) }
          acked = @engine.stream_group_ack(path, group, ids, now)
          mutated = true if acked > 0
          acked
        when "stream.group.pending"
          path = require_path(request)
          group = opt_string(opts, "group") || raise ClientError.new("ERR", "stream.group.pending requires 'group'")
          consumer = opt_string(opts, "consumer")
          @engine.stream_group_pending(path, group, consumer, now).map do |p|
            h = Hash(String, Value).new(initial_capacity: 4)
            h["id"] = p.id.to_s
            h["consumer"] = p.consumer
            h["delivered_at"] = p.delivered_at
            h["deliveries"] = p.deliveries.to_i64
            h.as(Value)
          end

          # --- Sorted Sets ---
        when "zset.add"
          path = require_path(request)
          entries = parse_zset_entries(request)
          added = @engine.zset_add(path, entries, now)
          mutated = true
          notify_path = path
          notify_op = "zset.add"
          added
        when "zset.rem"
          path = require_path(request)
          members = required_array(request)
          removed = @engine.zset_rem(path, members, now)
          mutated = true if removed > 0
          removed
        when "zset.score"
          path = require_path(request)
          @engine.zset_score(path, request.value, now)
        when "zset.rank"
          path = require_path(request)
          @engine.zset_rank(path, request.value, reverse: opt_bool(opts, "reverse"), now: now)
        when "zset.range"
          path = require_path(request)
          start_idx = opt_int64(opts, "start") || 0_i64
          stop_idx = opt_int64(opts, "stop") || -1_i64
          reverse = opt_bool(opts, "reverse")
          @engine.zset_range(path, start_idx, stop_idx, reverse, now).map { |i| i.to_value.as(Value) }
        when "zset.range_by_score"
          path = require_path(request)
          min = opt_float64(opts, "min") || -Float64::INFINITY
          max = opt_float64(opts, "max") || Float64::INFINITY
          limit = opt_int64(opts, "limit").try(&.to_i32)
          reverse = opt_bool(opts, "reverse")
          @engine.zset_range_by_score(path, min, max, limit, reverse, now).map { |i| i.to_value.as(Value) }
        when "zset.incr"
          path = require_path(request)
          delta = opt_float64(opts, "delta") || raise ClientError.new("ERR", "zset.incr requires 'delta'")
          score = @engine.zset_incr(path, request.value, delta, now)
          mutated = true
          score
        when "zset.card"
          path = require_path(request)
          @engine.zset_card(path, now)
        when "zset.pop_min", "zset.pop_max"
          path = require_path(request)
          count = (opt_int64(opts, "count") || 1_i64).to_i32
          items = @engine.zset_pop(path, max: op == "zset.pop_max", count: count, now: now)
          mutated = true unless items.empty?
          items.map { |i| i.to_value.as(Value) }

          # --- Bloom Filters ---
        when "bloom.add"
          path = require_path(request)
          items = required_array(request)
          cap = opt_int64(opts, "capacity") || Data::BloomFilterData::DEFAULT_CAPACITY
          err = opt_float64(opts, "error_rate") || Data::BloomFilterData::DEFAULT_ERROR_RATE
          unless 1 <= cap <= MAX_BLOOM_CAPACITY && 0 < err < 1
            raise ClientError.new("BADREQUEST", "bloom.add capacity must be from 1 to #{MAX_BLOOM_CAPACITY}, and error_rate between 0 and 1")
          end
          added = @engine.bloom_add(path, items, capacity: cap, error_rate: err, now: now)
          mutated = true if added > 0
          added
        when "bloom.exists"
          path = require_path(request)
          @engine.bloom_exists?(path, request.value, now)
        when "bloom.info"
          path = require_path(request)
          @engine.bloom_info(path, now)

          # --- HyperLogLog ---
        when "hll.add"
          path = require_path(request)
          items = required_array(request)
          changed = @engine.hll_add(path, items, now)
          mutated = true if changed
          changed
        when "hll.count"
          path = require_path(request)
          @engine.hll_count(path, now)
        when "hll.merge"
          dest = require_path(request)
          sources = opt_string_array(opts, "sources") ||
                    raise ClientError.new("ERR", "hll.merge requires opts.sources array")
          count = @engine.hll_merge(dest, sources, now)
          mutated = true
          count

          # --- Time Series ---
        when "ts.add"
          path = require_path(request)
          val = ValueHelpers.as_float64(request.value) ||
                raise ClientError.new("ERR", "ts.add requires a numeric value")
          sample = @engine.ts_add(
            path, val,
            timestamp_ms: opt_int64(opts, "timestamp_ms"),
            max_age_ms: opt_int64(opts, "max_age_ms"),
            max_len: opt_int64(opts, "max_len"),
            now: now
          )
          mutated = true
          notify_path = path
          notify_op = "ts.add"
          notify_value = sample.to_value
          sample.to_value
        when "ts.range"
          path = require_path(request)
          from_ms = opt_int64(opts, "from_ms") || Int64::MIN
          to_ms = opt_int64(opts, "to_ms") || Int64::MAX
          @engine.ts_range(path, from_ms, to_ms, now).map { |s| s.to_value.as(Value) }
        when "ts.latest"
          path = require_path(request)
          @engine.ts_latest(path, now).try(&.to_value)
        when "ts.aggregate"
          path = require_path(request)
          agg = opt_string(opts, "agg") || "avg"
          bucket_ms = opt_int64(opts, "bucket_ms") || raise ClientError.new("ERR", "ts.aggregate requires 'bucket_ms'")
          from_ms = opt_int64(opts, "from_ms") || Int64::MIN
          to_ms = opt_int64(opts, "to_ms") || Int64::MAX
          @engine.ts_aggregate(path, agg, bucket_ms, from_ms, to_ms, now).map { |s| s.to_value.as(Value) }
        when "ts.len"
          path = require_path(request)
          @engine.ts_len(path, now)

          # --- Bitmaps (on Bytes) ---
        when "bit.get"
          path = require_path(request)
          offset = opt_int64(opts, "offset") || raise ClientError.new("ERR", "bit.get requires 'offset'")
          @engine.bit_get(path, offset, now)
        when "bit.set"
          path = require_path(request)
          offset = opt_int64(opts, "offset") || raise ClientError.new("ERR", "bit.set requires 'offset'")
          bit = ValueHelpers.as_int64(request.value) || raise ClientError.new("ERR", "bit.set requires value 0 or 1")
          old_bit = @engine.bit_set(path, offset, bit, now)
          mutated = true
          old_bit
        when "bit.count"
          path = require_path(request)
          start_b = opt_int64(opts, "start") || 0_i64
          end_b = opt_int64(opts, "end") || -1_i64
          @engine.bit_count(path, start_b, end_b, now)
        when "bit.op"
          dest = require_path(request)
          bitop = opt_string(opts, "op") || raise ClientError.new("ERR", "bit.op requires opts.op (and|or|xor|not)")
          sources = opt_string_array(opts, "sources") || raise ClientError.new("ERR", "bit.op requires opts.sources")
          len = @engine.bit_op(bitop, dest, sources, now)
          mutated = true
          len

          # --- Opt-in Secondary Indexes ---
        when "index.create"
          name = opt_string(opts, "name") || raise ClientError.new("ERR", "index.create requires opts.name")
          prefix = require_path(request)
          field_path = opt_string(opts, "field") || raise ClientError.new("ERR", "index.create requires opts.field")
          @engine.index_create(name, prefix, field_path, now)
        when "index.drop"
          name = opt_string(opts, "name") || raise ClientError.new("ERR", "index.drop requires opts.name")
          @engine.index_drop(name)
        when "index.list"
          @engine.index_list
        when "index.query"
          name = opt_string(opts, "name") || raise ClientError.new("ERR", "index.query requires opts.name")
          include_values = opt_bool(opts, "include_values")
          @engine.index_query(name, request.value, include_values: include_values, now: now)

          # --- Sharding / Topology ---
        when "shard.set_depth"
          prefix = require_path(request)
          depth = required_int(request).to_i32
          @engine.set_depth(prefix, depth, now)
          true
        when "shard.del_depth"
          prefix = require_path(request)
          @engine.remove_depth(prefix, now)
        when "shard.rules"
          rules = Hash(String, Value).new
          @engine.router.rules.each { |k, v| rules[k] = v.to_i64 }
          rules
        when "shard.route"
          path = require_path(request)
          route = @engine.router.route(path)
          res = Hash(String, Value).new
          res["single_shard"] = route.single_shard?
          res["slot"] = route.slot.try(&.to_i64)
          res["owner_key"] = route.owner_key
          res
        when "shard.stats"
          @engine.shards.map do |shard|
            s = Hash(String, Value).new
            s["id"] = shard.id.to_i64
            s["used_bytes"] = shard.used_bytes
            s["expiry_entries"] = shard.expiry_heap_size.to_i64
            s.as(Value)
          end
        else
          ClientError.new("UNKNOWNOP", "Unknown operation: #{request.op}")
        end

        # Every change to data is announced, with its value only where that is cheap.
        if mutated && notify_path.nil? && op != "batch" && Schema::WRITES.includes?(op)
          notify_path = request.path
          notify_op = op
        end

        if mutated && notify_path
          @engine.maintain_indexes_for(notify_path, now)
        end

        if !replaying && notify_path && notify_op && @broker.subscription_count > 0
          event = announcement(notify_path, notify_op, notify_value, stream_entry_event)
          events ? (events << event) : event.call
        end
        @engine.trim_memory(now) if grows

        result
      rescue ex : ClientError
        ex
      rescue ex : Exception
        ClientError.new("ERR", ex.message || ex.class.name)
      end

      private def announcement(path : String, op : String, value : Value, entry : {String, Data::StreamEntry}?) : Proc(Nil)
        -> do
          @broker.publish_stream_entry(entry[0], entry[1]) if entry
          @broker.publish_mutation(path, op, value)
        end
      end

      private def handle_hello : Hash(String, Value)
        info = Hash(String, Value).new
        info["server"] = "tremula"
        info["version"] = VERSION
        info["wire_version"] = Wire::PROTOCOL_VERSION.to_i64
        info["encoding"] = "cbor"
        info["max_frame_bytes"] = Wire::MAX_FRAME_BYTES.to_i64
        info["slots"] = @engine.router.slot_count.to_i64
        info
      end

      private def build_info(now : Time) : Hash(String, Value)
        info = Hash(String, Value).new
        info["version"] = VERSION
        info["slot_count"] = @engine.router.slot_count.to_i64
        info["default_shard_depth"] = @engine.router.default_depth.to_i64
        info["used_memory"] = @engine.total_used_bytes
        info["expiry_entries"] = @engine.total_expiry_entries.to_i64
        info["subscriptions"] = @broker.subscription_count.to_i64
        info["root_keys"] = @engine.dbsize(now)
        info["path_cache"] = @engine.path_cache.stats
        info
      end

      # Entries are `[member, score]` pairs.
      private def parse_zset_entries(request : Wire::Request) : Array({Value, Float64})
        required_array(request).map do |item|
          pair = item.as?(Array(Value))
          raise bad_value(request, "an array of [member, score] pairs") unless pair && pair.size == 2
          score = ValueHelpers.as_float64(pair[1])
          raise bad_value(request, "pairs with numeric scores") if score.nil? || score.nan?
          {pair[0], score}
        end
      end

      private def require_path(request : Wire::Request) : String
        request.path || raise ClientError.new("ERR", "#{request.op} requires a 'path'")
      end

      private def extract_expiry(opts : Hash(String, Value)?, now : Time) : Time?
        return unless opts
        if exp = opts["expires_at"]?.as?(Time)
          return exp
        end
        if ms = ValueHelpers.as_int64(opts["ttl_ms"]?)
          raise ClientError.new("BADREQUEST", "ttl_ms is out of range") unless -Shard::MAX_TTL_MS <= ms <= Shard::MAX_TTL_MS
          return now + ms.milliseconds
        end
        nil
      end

      private def opt_bool(opts : Hash(String, Value)?, key : String) : Bool
        return false unless opts
        ValueHelpers.as_bool(opts[key]?) || false
      end

      private def opt_int64(opts : Hash(String, Value)?, key : String) : Int64?
        return unless opts
        ValueHelpers.as_int64(opts[key]?)
      end

      private def opt_float64(opts : Hash(String, Value)?, key : String) : Float64?
        return unless opts
        ValueHelpers.as_float64(opts[key]?)
      end

      private def opt_string(opts : Hash(String, Value)?, key : String) : String?
        return unless opts
        ValueHelpers.as_string(opts[key]?)
      end

      private def opt_string_array(opts : Hash(String, Value)?, key : String) : Array(String)?
        return unless opts
        arr = opts[key]?.as?(Array(Value)) || return
        arr.map { |v| v.as?(String) || raise ClientError.new("ERR", "#{key} must contain strings") }
      end

      private def required_array(request : Wire::Request) : Array(Value)
        items = request.value.as?(Array(Value)) || raise bad_value(request, "an array")
        raise bad_value(request, "a non-empty array") if items.empty?
        items
      end

      private def required_int(request : Wire::Request) : Int64
        optional_int(request) || raise bad_value(request, "an integer")
      end

      private def optional_int(request : Wire::Request) : Int64?
        value = request.value
        value.is_a?(Int64?) ? value : raise bad_value(request, "an integer")
      end

      private def bad_value(request : Wire::Request, expected : String) : ClientError
        ClientError.new("BADREQUEST", "#{request.op} value must be #{expected}")
      end
    end
  end
end
