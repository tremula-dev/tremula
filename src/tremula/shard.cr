require "sync"
require "pathological"
require "./node"
require "./expiry_heap"
require "./memory_budget"
require "./navigator"
require "tremula/errors"
require "tremula/paths"
require "tremula/dotted_path"
require "./storage/node_codec"
require "tremula/wire/codec"

module Tremula
  # The data of one slot: a self-contained tree with its own lock, version counter,
  # expiry heap, and off-heap memory.
  #
  # Replicas and recovery repeat the writes of a primary, so writing has rules:
  #
  # - The result of a write depends only on the tree, its arguments, and `now`. Nodes
  #   that have expired count as absent, whether or not they have been removed yet.
  # - A write either succeeds or raises without having changed anything, and takes
  #   exactly one version if it changed something.
  # - Reads change nothing. If one is due to restart an idle expiry, `journal` decides.
  class Shard
    alias Path = Array(Pathological::PathSegment)

    abstract class Journal
      # Reading `path` should restart an idle expiry. Called with the shard locked.
      abstract def touched(path : String, now : Time) : Nil
    end

    # An idle expiry is moved once this fraction of it has gone by, not on every access.
    IDLE_GRANULARITY = 16

    getter id : Int32
    getter used_bytes : Int64 = 0_i64
    # Counts the writes. Never goes back, also not when the data is deleted.
    getter version : UInt64 = 0_u64
    # The latest time a recorded write has used. Later operations never use an earlier one.
    getter clock : Time = Time::UNIX_EPOCH
    # Whether the current `record` block changed anything.
    getter? dirty : Bool = false
    property journal : Journal?

    @root : Node
    @heap = ExpiryHeap.new
    @slab = SlabAllocator.new
    # Ownership roots, least recently used first. Only kept for LRU eviction.
    @access = Hash(String, Time).new
    @lock = Sync::RWLock.new(:reentrant)
    @writer = Atomic(Fiber?).new(nil)
    @has_idle_ttl = Atomic(Bool).new(false)
    # When something in a list expires for the first and for the last time. See `hides_something?`.
    @hides : {Time, Time}?
    @recording = false
    @touch_due = false
    # What `@heap` and `@access` were last counted as.
    @bookkeeping = 0_i64
    # At which size they are searched for what is no longer needed.
    @heap_check = 64
    @access_check = 64
    # The nodes from the root to the target of the current write, as far as they exist.
    @trail = Array(Node).new(8)

    def initialize(@id : Int32, @budget : MemoryBudget = MemoryBudget.new)
      @root = Node.new_map(version: 0_u64)
    end

    # The exclusive write lock is reentrant, so a sequence of operations can be made atomic.
    def synchronize(&)
      @lock.write do
        prev = @writer.get(:relaxed)
        @writer.set(Fiber.current, :relaxed)
        begin
          yield
        ensure
          @writer.set(prev, :relaxed)
        end
      end
    end

    # Shared read lock allowing concurrent readers when no idle-TTL touch or LRU
    # tracking is active on this shard. Falls back transparently to the write lock
    # when needed, and skips locking if the current fiber already owns the write lock.
    # Double-checks after acquiring the read lock to eliminate any TOCTOU with writers
    # introducing idle-TTL keys.
    def read_sync(&)
      return yield if @writer.get(:relaxed) == Fiber.current
      if !@has_idle_ttl.get(:acquire) && !@budget.track_access?
        @lock.lock_read
        if !@has_idle_ttl.get(:relaxed) && !@budget.track_access?
          begin
            return yield
          ensure
            @lock.unlock_read
          end
        end
        @lock.unlock_read
      end
      synchronize { yield }
    end

    # Runs one write (or one batch) that will be recorded, and yields the time it must
    # use. Afterwards `dirty?` tells whether there is anything to record.
    def record(now : Time, & : Time ->)
      synchronize do
        @clock = now if now > @clock
        @recording = true
        @dirty = false
        begin
          yield @clock
        ensure
          @recording = false
        end
      end
    end

    # --- Reading ---

    def get_dotted(dp : DottedPath | Pathological::EncodedPath, depth : Int32, now : Time = Time.utc) : Value
      read_dotted(dp, depth, now) { |node, time| node.try(&.to_value(time)) }
    end

    # Encodes the value directly from off-heap memory to `io`.
    def get_dotted_encoded(dp : DottedPath | Pathological::EncodedPath, depth : Int32, io : IO, now : Time = Time.utc) : Nil
      read_sync { get_dotted_encoded_unlocked(dp, depth, io, now) }
    end

    # Same as `get_dotted_encoded`, for callers that already hold `read_sync` or `synchronize`.
    # Must NOT re-enter `read_sync` because `Sync::RWLock` read locks cannot safely nest when a writer waits.
    def get_dotted_encoded_unlocked(dp : DottedPath | Pathological::EncodedPath, depth : Int32, io : IO, now : Time = Time.utc) : Nil
      read_dotted_unlocked(dp, depth, now) do |node, time|
        case v = node.try(&.value)
        when SlabHandle                 then Wire::Codec.encode_slab_handle(v, io)
        when Int64, Float64, Bool, Time then Wire::Codec.encode_value(v, io)
        else                                 Wire::Codec.encode_value(node.try(&.to_value(time)), io)
        end
      end
    end

    def exists_dotted_unlocked?(dp : DottedPath | Pathological::EncodedPath, depth : Int32, now : Time = Time.utc) : Bool
      read_dotted_unlocked(dp, depth, now) { |node, _| !node.nil? }
    end

    private def read_dotted(dp : DottedPath | Pathological::EncodedPath, depth : Int32, now : Time, &)
      read_sync do
        read_dotted_unlocked(dp, depth, now) { |node, time| yield node, time }
      end
    end

    private def read_dotted_unlocked(dp : DottedPath | Pathological::EncodedPath, depth : Int32, now : Time, &)
      now = clamp(now)
      track_access(dp.prefix_string(depth), now) if @budget.track_access?
      begin
        yield find_dotted(dp, now), now
      ensure
        settle_touch(now) { dp.is_a?(DottedPath) ? String.new(dp.bytes) : dp.prefix_string(dp.size) }
      end
    end

    # Yields the node at a concrete path, or nil.
    private def read(segments : Path, now : Time, &)
      read_sync do
        now = clamp(now)
        begin
          yield find(segments, now), now
        ensure
          settle_touch(now) { Paths.join(segments.take_while { |segment| concrete?(segment) }) }
        end
      end
    end

    def get(segments : Path, owner_key : String? = nil, now : Time = Time.utc) : Value
      read_sync do
        now = clamp(now)
        track_access(owner_key, now)
        query(segments, now) { |node, _| node.to_value(now) }
      end
    end

    def get_meta(segments : Path, owner_key : String? = nil, now : Time = Time.utc) : Hash(String, Value)?
      read_sync do
        now = clamp(now)
        track_access(owner_key, now)
        query(segments, now) do |node, expiry|
          Hash(String, Value){
            "value"        => node.to_value(now),
            "version"      => node.version.to_i64,
            "type"         => node.type_name,
            "pttl"         => remaining_ms(expiry, now),
            "approx_bytes" => node.total_bytes,
          }
        end
      end
    end

    def exists?(segments : Path, now : Time = Time.utc) : Bool
      read_sync do
        now = clamp(now)
        return live_children(@root, now) > 0 if segments.empty?
        !!lenient { query(segments, now) { true } }
      end
    end

    def type_of(segments : Path, now : Time = Time.utc) : String?
      read_sync { lenient { query(segments, clamp(now)) { |node, _| node.type_name } } }
    end

    def children(segments : Path, now : Time = Time.utc) : Array(String)
      read(segments, now) do |node, time|
        names = Array(String).new
        case v = node.try(&.value)
        when MapData  then v.each { |key, child| names << key unless child.expired?(time) }
        when ListData then v.each_index { |i| names << i.to_s }
        end
        names
      end
    end

    def memory_usage(segments : Path, now : Time = Time.utc) : Int64?
      read(segments, now) { |node, _| node.try(&.total_bytes) }
    end

    # Milliseconds until the node or one of its ancestors expires: -1 if never, -2 if
    # there is no such node.
    def pttl(segments : Path, now : Time = Time.utc) : Int64
      read_sync do
        now = clamp(now)
        return -1_i64 if segments.empty?
        nav = TreeNavigator.new(@root, now)
        begin
          nav.navigate(segments)
          remaining_ms(nav.effective_expiry, now)
        rescue Pathological::Error
          -2_i64
        end
      end
    end

    # The value without counting as an access.
    def peek(segments : Path, now : Time) : Value
      read_sync { live_node(segments, clamp(now)).try(&.to_value(now)) }
    end

    # The simple keys below a node, without counting as an access.
    def child_keys(segments : Path, now : Time) : Array(String)
      read_sync do
        now = clamp(now)
        keys = Array(String).new
        live_node(segments, now).try(&.map?).try &.each do |key, child|
          keys << key if !child.expired?(now) && !key.empty? && key.each_byte.all? { |byte| Paths.key_byte?(byte) }
        end
        keys
      end
    end

    # --- Writing ---

    # Restarts the idle expiries along the path, as reading it would.
    def touch(segments : Path, now : Time = Time.utc) : Bool
      synchronize do
        validate_concrete_path!(segments)
        exists = !find(segments, clamp(now)).nil?
        settle_touch(now) { Paths.join(segments) }
        exists
      end
    end

    # Creates or replaces a leaf that has no expiry, without parsing the path.
    def set_dotted(dp : DottedPath | Pathological::EncodedPath, depth : Int32, value : Value, now : Time = Time.utc) : Bool
      synchronize do
        if value.is_a?(String | Bytes | Int64 | Float64 | Bool | Time) && trace_dotted(dp, now)
          node = @trail.last
          unless node.value.is_a?(MapData | ListData)
            replace_value(node, value)
            node.expires_at = nil
            node.idle_ttl_ms = nil
            commit
            track_access(dp.prefix_string(depth), now) if @budget.track_access?
            return true
          end
        end
        set(dp.to_segments, value, owner_key: dp.prefix_string(depth), now: now)
      end
    end

    # Zero-copy leaf SET for raw String/Bytes slices directly from the wire frame buffer
    # into off-heap SlabAllocator (reusing the existing slab slot in-place when same size class!).
    def set_dotted_raw(dp : DottedPath | Pathological::EncodedPath, depth : Int32, raw_bytes : Bytes, is_string : Bool, now : Time = Time.utc) : Bool
      synchronize do
        if trace_dotted(dp, now)
          node = @trail.last
          unless node.value.is_a?(MapData | ListData)
            replace_value_raw(node, raw_bytes, is_string)
            node.expires_at = nil
            node.idle_ttl_ms = nil
            commit
            track_access(dp.prefix_string(depth), now) if @budget.track_access?
            return true
          end
        end
        val : Value = is_string ? String.new(raw_bytes) : raw_bytes.dup
        set(dp.to_segments, val, owner_key: dp.prefix_string(depth), now: now)
      end
    end

    # Direct CBOR -> `Node` + `SlabAllocator` SET for structured maps/arrays/sets
    # without allocating intermediate `Hash(String, Value)` / `Array(Value)` / `String`s.
    def set_dotted_cbor(dp : DottedPath | Pathological::EncodedPath, depth : Int32, cbor_bytes : Bytes, now : Time = Time.utc) : Bool
      synchronize do
        if trace_dotted(dp, now)
          @trail.pop
          parent = @trail.last
          if map = parent.map?
            version = @version + 1
            node = Storage::NodeCodec.decode_value_node(cbor_bytes, @slab, version)
            key = KeyIntern.intern_bytes(dp.segment_bytes(dp.size - 1))
            put_child(parent, map, key, node)
            commit
            track_access(dp.prefix_string(depth), now) if @budget.track_access?
            return true
          end
        elsif @trail.size == dp.size
          parent = @trail.last
          if map = parent.map?
            version = @version + 1
            node = Storage::NodeCodec.decode_value_node(cbor_bytes, @slab, version)
            key = KeyIntern.intern_bytes(dp.segment_bytes(dp.size - 1))
            put_child(parent, map, key, node)
            commit
            track_access(dp.prefix_string(depth), now) if @budget.track_access?
            return true
          end
        end
        segments = dp.to_segments
        validate_concrete_path!(segments)
        trace(segments, now)
        put(segments, now) do |ver|
          Storage::NodeCodec.decode_value_node(cbor_bytes, @slab, ver)
        end
        track_access(dp.prefix_string(depth), now) if @budget.track_access?
        true
      end
    end

    def incr_by_dotted(dp : DottedPath | Pathological::EncodedPath, depth : Int32, delta : Int64, now : Time = Time.utc) : Int64
      synchronize do
        return incr_by(dp.to_segments, delta, dp.prefix_string(depth), now) unless trace_dotted(dp, now)
        track_access(dp.prefix_string(depth), now) if @budget.track_access?
        increment(@trail.last, delta)
      end
    end

    def exists_dotted?(dp : DottedPath | Pathological::EncodedPath, depth : Int32, now : Time = Time.utc) : Bool
      read_dotted(dp, depth, now) { |node, _| !node.nil? }
    end

    def delete_dotted(dp : DottedPath | Pathological::EncodedPath, now : Time = Time.utc) : Int64
      synchronize do
        return 0_i64 unless trace_dotted(dp, now)
        @trail.pop
        parent = @trail.last
        if map = parent.map?
          key_bytes = dp.segment_bytes(dp.size - 1)
          if @undo
            unlink(parent, String.new(key_bytes))
            commit
            return 1_i64
          elsif removed = map.delete_bytes(key_bytes)
            entry_bytes = Node.entry_bytes(key_bytes.size)
            parent.own_bytes -= entry_bytes
            settle(-(entry_bytes + removed.release!(@slab)))
            commit
            return 1_i64
          end
        end
        0_i64
      end
    end

    # Maximum TTL/idle TTL accepted so `Time` arithmetic cannot overflow.
    MAX_TTL_MS = 1000_i64 * 365 * 24 * 60 * 60 * 1000

    def set(
      segments : Path,
      value : Value,
      expires_at : Time? = nil,
      idle_ttl_ms : Int64? = nil,
      nx : Bool = false,
      xx : Bool = false,
      keep_ttl : Bool = false,
      if_version : UInt64? = nil,
      owner_key : String? = nil,
      now : Time = Time.utc,
    ) : Bool
      Members.check_sets(value)
      synchronize do
        validate_concrete_path!(segments)
        if idle = idle_ttl_ms
          raise ClientError.new("BADREQUEST", "idle_ttl_ms must be between 1 and #{MAX_TTL_MS}") unless 1 <= idle <= MAX_TTL_MS
          @has_idle_ttl.set(true, :release)
        end
        existing = trace(segments, now) ? @trail.last : nil
        return false if nx && existing
        return false if xx && existing.nil?
        return false if if_version && existing.try(&.version) != if_version

        if keep_ttl && existing
          expires_at = existing.expires_at
          idle_ttl_ms = existing.idle_ttl_ms
        end
        expires_at ||= now + idle_ttl_ms.milliseconds if idle_ttl_ms

        put(segments, now) do |version|
          Node.from_value(value, @slab, version, expires_at: expires_at, idle_ttl_ms: idle_ttl_ms)
        end
        track_access(owner_key, now)
        true
      end
    end

    # Merges maps recursively. Anything else replaces what was there, but not its expiry.
    def merge(segments : Path, value : Value, expires_at : Time? = nil, owner_key : String? = nil, now : Time = Time.utc) : Bool
      Members.check_sets(value)
      synchronize do
        validate_concrete_path!(segments)
        raise ClientError.new("BADREQUEST", "null cannot be stored") if value.nil?
        if trace(segments, now)
          merge_into(@trail.last, value, now, @version + 1, @trail.size - 1, (@undo.try(&.marks.size) || 0) - 1)
          commit
          if expires_at
            @trail.last.expires_at = expires_at
            schedule(@trail.last, segments)
          end
        else
          put(segments, now) { |version| Node.from_value(value, @slab, version, expires_at: expires_at) }
        end
        track_access(owner_key, now)
        true
      end
    end

    # Returns the number of nodes removed, not counting what was below them.
    def delete(segments : Path, now : Time = Time.utc) : Int64
      synchronize do
        if segments.empty?
          count = live_children(@root, now)
          flush!
          return count
        end
        validate_concrete_path!(segments)
        return 0_i64 unless trace(segments, now)
        remove_target(segments)
        1_i64
      end
    end

    def expire(segments : Path, expires_at : Time, idle_ttl_ms : Int64? = nil, now : Time = Time.utc) : Bool
      synchronize do
        validate_concrete_path!(segments)
        if idle = idle_ttl_ms
          raise ClientError.new("BADREQUEST", "idle_ttl_ms must be between 1 and #{MAX_TTL_MS}") unless 1 <= idle <= MAX_TTL_MS
          @has_idle_ttl.set(true, :release)
        end
        return false unless trace(segments, now)
        if expires_at <= now
          remove_target(segments)
        else
          target = @trail.last
          target.expires_at = expires_at
          target.idle_ttl_ms = idle_ttl_ms
          commit
          schedule(target, segments)
        end
        true
      end
    end

    def persist(segments : Path, now : Time = Time.utc) : Bool
      synchronize do
        validate_concrete_path!(segments)
        return false unless trace(segments, now) && @trail.last.expires_at
        @trail.last.expires_at = nil
        @trail.last.idle_ttl_ms = nil
        commit
        true
      end
    end

    # --- Leases ---

    def lease_acquire(segments : Path, ttl_ms : Int64, owner : String, owner_key : String? = nil, now : Time = Time.utc) : Hash(String, Value)
      synchronize do
        validate_concrete_path!(segments)
        raise ClientError.new("BADREQUEST", "ttl_ms must be between 1 and #{MAX_TTL_MS}") unless 1 <= ttl_ms <= MAX_TTL_MS
        if trace(segments, now)
          holder = @trail.last.map?.try(&.["owner"]?).try(&.to_value(now))
          return Hash(String, Value){"acquired" => false, "owner" => holder}
        end

        expires_at = now + ttl_ms.milliseconds
        fence = 0_i64
        put(segments, now) do |version|
          fence = version.to_i64
          lease = Hash(String, Value){"owner" => owner, "fence" => fence}
          Node.from_value(lease, @slab, version, expires_at: expires_at)
        end
        track_access(owner_key, now)
        Hash(String, Value){"acquired" => true, "owner" => owner, "fence" => fence, "expires_at" => expires_at}
      end
    end

    def lease_renew(segments : Path, fence : UInt64, ttl_ms : Int64, now : Time = Time.utc) : Hash(String, Value)
      synchronize do
        validate_concrete_path!(segments)
        raise ClientError.new("BADREQUEST", "ttl_ms must be between 1 and #{MAX_TTL_MS}") unless 1 <= ttl_ms <= MAX_TTL_MS
        unless trace(segments, now) && holds_lease?(@trail.last, fence)
          return Hash(String, Value){"renewed" => false}
        end

        expires_at = now + ttl_ms.milliseconds
        lease = @trail.last
        commit
        lease.expires_at = expires_at
        new_fence = lease.map?.not_nil!["fence"]
        @undo.try do |undo|
          undo.mark_below(undo.marks.size - 1, "fence")
          undo.preserve(new_fence)
          add_step(undo, Undo::ContentStep.new(new_fence, owned: true), @trail.size)
        end
        new_fence.value = @version.to_i64
        new_fence.version = @version
        schedule(lease, segments)
        Hash(String, Value){"renewed" => true, "fence" => @version.to_i64, "expires_at" => expires_at}
      end
    end

    def lease_release(segments : Path, fence : UInt64, now : Time = Time.utc) : Bool
      synchronize do
        validate_concrete_path!(segments)
        return false unless trace(segments, now) && holds_lease?(@trail.last, fence)
        remove_target(segments)
        true
      end
    end

    private def holds_lease?(node : Node, fence : UInt64) : Bool
      node.map?.try(&.["fence"]?).try(&.value) == fence.to_i64
    end

    # --- Numbers and booleans ---

    def incr_by(segments : Path, delta : Int64, owner_key : String? = nil, now : Time = Time.utc) : Int64
      synchronize do
        validate_concrete_path!(segments)
        track_access(owner_key, now)
        return increment(@trail.last, delta) if trace(segments, now)
        put(segments, now) { |version| Node.new(delta, version: version) }
        delta
      end
    end

    def incr_by_float(segments : Path, delta : Float64, owner_key : String? = nil, now : Time = Time.utc) : Float64
      synchronize do
        validate_concrete_path!(segments)
        track_access(owner_key, now)
        unless trace(segments, now)
          put(segments, now) { |version| Node.new(delta, version: version) }
          return delta
        end

        node = @trail.last
        current = case v = node.value
                  when Float64, Int64 then v.to_f64
                  when SlabHandle     then v.to_value.as?(String).try(&.to_f64?)
                  end
        raise wrong_type(node, "a number") unless current
        replace_value(node, current + delta)
        commit
        current + delta
      end
    end

    def toggle(segments : Path, owner_key : String? = nil, now : Time = Time.utc) : Bool
      synchronize do
        validate_concrete_path!(segments)
        track_access(owner_key, now)
        unless trace(segments, now)
          put(segments, now) { |version| Node.new(true, version: version) }
          return true
        end

        node = @trail.last
        current = node.value
        raise wrong_type(node, "a boolean") unless current.is_a?(Bool)
        @undo.try { |undo| add_step(undo, Undo::ContentStep.new(node, owned: true)) }
        node.value = !current
        commit
        !current
      end
    end

    private def increment(node : Node, delta : Int64) : Int64
      current = case v = node.value
                when Int64      then v
                when SlabHandle then v.to_value.as?(String).try(&.to_i64?)
                end
      raise wrong_type(node, "an integer") unless current
      sum = begin
        current + delta
      rescue OverflowError
        raise ClientError.new("ERR", "The result does not fit in a 64-bit integer")
      end
      replace_value(node, sum)
      commit
      sum
    end

    # --- Maintenance ---

    # Frees up to `max` nodes that expired by `now`, and yields their paths. Whether a
    # node was already freed makes no difference to any other operation, as long as none
    # uses an earlier time afterwards.
    def sweep(now : Time, max : Int32 = Int32::MAX, & : Path ->) : Int32
      freed = 0
      synchronize do
        while freed < max && (entry = @heap.peek?) && entry.at <= now
          @heap.pop?
          parent = @root
          entry.segments.each(within: 0...-1) do |segment|
            break unless parent = parent.try { |node| stored_child(node, segment) }
          end
          key = entry.segments.last
          next unless parent && (node = stored_child(parent, key)) && node.queued_at == entry.at

          node.queued_at = nil
          if !node.expired?(now)
            schedule(node, entry.segments)
          elsif key.is_a?(Pathological::KeySegment)
            unlink(parent, key.key)
            freed += 1
            yield entry.segments
          else
            # Expired list elements stay, because removing one would renumber the others.
          end
        end
        count_bookkeeping
      end
      freed
    end

    def sweep(now : Time, max : Int32 = Int32::MAX) : Int32
      sweep(now, max) { }
    end

    def flush! : Nil
      synchronize do
        if undo = @undo
          settle(Node.new_map.own_bytes - @root.total_bytes)
          add_step(undo, Undo::RootStep.new(self, @root))
          undo.flushed = true
          @root = Node.new_map(version: @version)
          @trail.clear
        else
          clear_data
        end
        @trail << @root
        commit
      end
    end

    def expiry_heap_size : Int32
      read_sync { @heap.size + @guarded.size }
    end

    # What eviction should remove from this shard next, and how it compares with the
    # candidates of other shards (lowest first).
    def victim(now : Time) : {Path, Time}?
      synchronize do
        case @budget.policy
        in .no_eviction? then nil
        in .all_keys_lru?
          while entry = @access.first?
            key, time = entry
            segments = Paths.parse(key)
            return {segments, time} if live_node(segments, now)
            @access.delete(key)
            count_bookkeeping
          end
          nil
        in .volatile_ttl?
          sweep(now)
          while entry = @heap.peek?
            node = live_node(entry.segments, now)
            return {entry.segments, entry.at} if node && node.expires_at == entry.at
            @heap.pop?
            count_bookkeeping
            if node && node.queued_at == entry.at
              node.queued_at = nil
              schedule(node, entry.segments)
            end
          end
          nil
        end
      end
    end

    # What could be removed next, at most `count` paths. The data stays as it is, so this can be used
    # with a copy, too. Nothing else evicts from those, so notes about what is gone have to be
    # dropped here: they are the oldest ones, and there would soon be nothing else to be found.
    def victims(count : Int32, now : Time) : Array(Path)
      found = Array(Path).new
      synchronize do
        case @budget.policy
        in .no_eviction?
        in .all_keys_lru?
          while (oldest = @access.first_key?) && stored_node(Paths.parse(oldest)).nil?
            @access.delete(oldest)
          end
          @access.each_key do |key|
            break if found.size >= count
            segments = Paths.parse(key)
            found << segments if live_node(segments, now)
          end
        in .volatile_ttl?
          @heap_check = drop_stale_reminders(@heap) if (first = @heap.peek?) && stored_node(first.segments).nil?
          @heap.each do |entry|
            break if found.size >= count
            node = live_node(entry.segments, now)
            found << entry.segments if node && node.queued_at == entry.at && node.expires_at
          end
        end
        count_bookkeeping
      end
      found
    end

    # --- Whole-shard state ---

    # The version of what is stored at a path, or else of the closest node above that is
    # there. The second value tells which of the two it is.
    def nearest_version(segments : Path) : {UInt64, Bool}
      read_sync do
        node = @root
        segments.each { |segment| node = stored_child(node, segment) || return {node.version, false} }
        {node.version, true}
      end
    end

    # The complete state, for `load`.
    def dump : Value
      synchronize do
        [@version.to_i64, @clock, Storage::NodeCodec.encode(@root)] of Value
      end
    end

    # Streams the exact same CBOR payload as `Wire::Codec.encode_value(dump, io)`
    # directly from `@root` + `@slab` without allocating an intermediate `Value` tree.
    def dump_cbor(io : IO) : Nil
      synchronize do
        Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, 3_u64)
        Wire::Codec.encode_value(@version.to_i64, io)
        Wire::Codec.encode_value(@clock, io)
        Storage::NodeCodec.encode_cbor(@root, io)
      end
    end

    # Replaces everything with the result of `dump`. `owner_roots` finds the ownership
    # roots in the new tree, which eviction needs to know.
    def load(state : Value, & : Node -> Array(String)) : Nil
      synchronize do
        version, clock, tree = state.as(Array(Value))
        clear_data
        @version = version.as(Int64).to_u64
        @clock = clock.as(Time)
        @root = Storage::NodeCodec.decode(tree, @slab)
        settle(@root.total_bytes - Node.new_map.own_bytes)
        schedule_all(@root, Path.new)
        yield(@root).each { |key| @access[key] = @clock } if @budget.track_access?
        count_bookkeeping
      end
    end

    # Streams a CBOR snapshot directly into `@root` + `@slab` without allocating an
    # intermediate `Hash`/`Array`/`String` tree.
    def load_cbor(r : Pointer(Wire::SliceReader), & : Node -> Array(String)) : Nil
      synchronize do
        initial = r.value.read_byte
        unless (initial >> 5) == Wire::Codec::MAJOR_ARRAY
          raise Error.new("Invalid shard snapshot: expected array")
        end
        len = Wire::Codec.read_length_from(r, initial & 0x1f_u8)
        raise Error.new("Invalid shard snapshot: expected 3 elements, got #{len}") unless len == 3
        r.value.reserve(3)

        r.value.unreserve(1)
        version = Wire::Codec.read_value_from(r, Wire::Codec::MAX_DEPTH).as(Int64).to_u64
        r.value.unreserve(1)
        clock = Wire::Codec.read_value_from(r, Wire::Codec::MAX_DEPTH).as(Time)
        r.value.unreserve(1)

        clear_data
        @version = version
        @clock = clock
        @root = Storage::NodeCodec.decode_cbor(r, @slab, Wire::Codec::MAX_DEPTH)
        settle(@root.total_bytes - Node.new_map.own_bytes)
        schedule_all(@root, Path.new)
        yield(@root).each { |key| @access[key] = @clock } if @budget.track_access?
        count_bookkeeping
      end
    end

    # Forgets everything, including the version.
    def reset! : Nil
      synchronize do
        clear_data
        @version = 0_u64
        @clock = Time::UNIX_EPOCH
      end
    end

    # --- Finding nodes ---

    @[AlwaysInline]
    private def clamp(now : Time) : Time
      now < @clock ? @clock : now
    end

    # The child as stored, even if it has expired.
    private def stored_child(node : Node, segment : Pathological::PathSegment) : Node?
      case segment
      when Pathological::KeySegment then node.map?.try(&.[segment.key]?)
      when Pathological::IndexSegment
        node.list?.try do |list|
          index = resolve_index(list, segment)
          list[index] if index
        end
      end
    end

    private def stored_node(segments : Path) : Node?
      node = @root
      segments.each { |segment| node = stored_child(node, segment) || return }
      node
    end

    # The node if it hasn't expired. Doesn't count as an access.
    private def live_node(segments : Path, now : Time) : Node?
      node = @root
      segments.each do |segment|
        node = stored_child(node, segment) || return
        return if node.expired?(now)
      end
      node
    end

    private def resolve_index(list : ListData, segment : Pathological::IndexSegment) : Int32?
      index = segment.index < 0 ? list.size + segment.index : segment.index
      index if 0 <= index < list.size
    end

    # The child if it hasn't expired. Counts as an access to it.
    @[AlwaysInline]
    private def visit(child : Node?, now : Time) : Node?
      return if child.nil? || child.expired?(now)
      if idle = child.idle_ttl_ms
        restart_idle(child, idle, now)
      end
      child
    end

    private def restart_idle(node : Node, idle : Int64, now : Time) : Nil
      target = now + idle.milliseconds
      if current = node.expires_at
        # It can have been given more time than that, which being used must not take away. Besides, reminders are only
        # good for what expires later.
        return if (target - current).total_milliseconds < Math.max(1, idle // IDLE_GRANULARITY)
      end
      if @recording || @journal.nil?
        @undo.try(&.preserve(node))
        node.expires_at = target
        @dirty = true
      else
        @touch_due = true
      end
    end

    # Reports an idle expiry that the preceding read found to be due.
    private def settle_touch(now : Time, & : -> String) : Nil
      return unless @touch_due
      @touch_due = false
      @journal.try(&.touched(yield, now)) unless @recording
    end

    private def find_dotted(dp : DottedPath | Pathological::EncodedPath, now : Time) : Node?
      current = @root
      # Reading restarts idle expiries.
      @undo.try(&.mark(dp))
      dp.size.times do |i|
        map = current.map? || raise wrong_type(current, "a map")
        current = visit(map.get_bytes?(dp.segment_bytes(i)), now) || return
      end
      current
    end

    private def find(segments : Path, now : Time) : Node?
      current = @root
      @undo.try(&.mark(segments))
      segments.each { |segment| current = visit(stored_child(current, segment), now) || return }
      current
    end

    # Fills `@trail`. Returns whether the whole path exists.
    private def trace(segments : Path, now : Time) : Bool
      current = @root
      @trail.clear
      @trail << current
      undo = @undo
      undo.try(&.mark(segments))
      undo.try(&.preserve(current))
      segments.each do |segment|
        current = visit(stored_child(current, segment), now) || return false
        undo.try(&.preserve(current))
        @trail << current
      end
      true
    end

    private def trace_dotted(dp : DottedPath | Pathological::EncodedPath, now : Time) : Bool
      current = @root
      @trail.clear
      @trail << current
      undo = @undo
      undo.try(&.mark(dp))
      undo.try(&.preserve(current))
      dp.size.times do |i|
        current = visit(current.map?.try(&.get_bytes?(dp.segment_bytes(i))), now) || return false
        undo.try(&.preserve(current))
        @trail << current
      end
      true
    end

    # Yields the node that a path expression results in and its effective expiry, or
    # returns nil if nothing matches.
    private def query(segments : Path, now : Time, & : Node, Time? -> T) : T? forall T
      concrete = segments.index { |segment| !concrete?(segment) }
      if concrete.nil?
        node, expiry = find_strict(segments, now) || return
        return yield node, expiry
      end

      # What the expression starts from has been accessed even if nothing matches.
      find(segments[0, concrete], now)
      nav = TreeNavigator.new(@root, now)
      begin
        nav.navigate(segments)
      rescue Pathological::PathNotFoundError | Pathological::IndexOutOfBoundsError
        return
      rescue ex : Pathological::WrongTypeError
        raise WrongTypeError.new(ex.message || "Wrong type")
      end
      yield nav.current, nav.effective_expiry
    ensure
      settle_touch(now) { Paths.join(segments.take_while { |segment| concrete?(segment) }) }
    end

    # Raises if the path leads through something that can't have children.
    private def find_strict(segments : Path, now : Time) : {Node, Time?}?
      current = @root
      expiry : Time? = nil
      @undo.try(&.mark(segments))
      segments.each do |segment|
        if segment.is_a?(Pathological::KeySegment)
          raise wrong_type(current, "a map") unless current.map?
        else
          raise wrong_type(current, "a list") unless current.list?
        end
        current = visit(stored_child(current, segment), now) || return
        if (own = current.expires_at) && (expiry.nil? || own < expiry)
          expiry = own
        end
      end
      {current, expiry}
    end

    private def lenient(&)
      yield
    rescue WrongTypeError | Pathological::Error
      nil
    end

    private def remaining_ms(expiry : Time?, now : Time) : Int64
      expiry ? Math.max(0_i64, (expiry - now).total_milliseconds.to_i64) : -1_i64
    end

    private def live_children(node : Node, now : Time) : Int64
      count = 0_i64
      node.map?.try(&.each_value { |child| count += 1 unless child.expired?(now) })
      count
    end

    private def concrete?(segment : Pathological::PathSegment) : Bool
      segment.is_a?(Pathological::KeySegment | Pathological::IndexSegment)
    end

    private def validate_concrete_path!(segments : Path) : Nil
      raise InvalidPathError.new("This operation needs a path below the root") if segments.empty?
      segments.each do |segment|
        raise InvalidPathError.new("Write operations require a concrete path, got #{segment}") unless concrete?(segment)
      end
    end

    private def wrong_type(node : Node, expected : String) : WrongTypeError
      WrongTypeError.new("The value is a #{node.type_name}, not #{expected}")
    end

    # --- Changing nodes ---

    # Gives the nodes in `@trail` the next version.
    private def commit : Nil
      @version += 1
      @trail.each(&.version = @version)
      @dirty = true
    end

    # Stores the node that the block returns at `segments`, which must have been traced.
    # Creates the maps leading to it. The block isn't called if that is impossible.
    private def put(segments : Path, now : Time, & : UInt64 -> Node) : Nil
      @trail.pop if @trail.size > segments.size
      check_creatable!(segments)
      version = @version + 1
      node = yield version
      node.version = version
      target = node

      level = @trail.size - 1
      (segments.size - 1).downto(level + 1) do |i|
        map = MapData.new(initial_capacity: 1)
        map[segments[i].as(Pathological::KeySegment).key] = node
        node = Node.new(map, version: version)
      end
      link(segments[0..level], node)
      commit
      schedule(target, segments)
    end

    private def check_creatable!(segments : Path) : Nil
      container = @trail.last
      case segment = segments[@trail.size - 1]
      when Pathological::KeySegment
        raise wrong_type(container, "a map") unless container.map?
      when Pathological::IndexSegment
        list = container.list? || raise wrong_type(container, "a list")
        unless resolve_index(list, segment)
          raise ClientError.new("ERR", "Index #{segment.index} is out of bounds for a list of #{list.size}")
        end
      end
      segments.each(within: @trail.size..) do |missing|
        unless missing.is_a?(Pathological::KeySegment)
          raise WrongTypeError.new("There is no list for #{missing} to refer to")
        end
      end
    end

    # Puts `node` into the last node of `@trail`, replacing the child that may be there.
    private def link(segments : Path, node : Node) : Nil
      container = @trail.last
      case segment = segments.last
      when Pathological::KeySegment
        put_child(container, container.map?.not_nil!, segment.key, node)
      when Pathological::IndexSegment
        list = container.list?.not_nil!
        index = resolve_index(list, segment).not_nil!
        @undo.try do |undo|
          add_step(undo, Undo::ReplaceStep.new(list, index, list[index]))
          undo.fresh << node
        end
        settle(node.total_bytes - release_item(list[index]))
        list[index] = node
      end
    end

    # Puts `node` into a map, in the place of what may be there.
    private def put_child(parent : Node, map : MapData, key : String, node : Node, depth : Int32 = @trail.size - 1) : Nil
      old = map[key]?
      if undo = @undo
        if map.rebuilds?(fresh: old.nil?)
          add_step(undo, Undo::RebuiltStep.new(map), depth)
          map.rebuild
        end
        add_step(undo, Undo::ChildStep.new(map, key, old), depth)
        settle(-old.total_bytes) if old
      elsif old
        settle(-old.release!(@slab))
      end
      unless old
        parent.own_bytes += Node.entry_bytes(key)
        settle(Node.entry_bytes(key))
      end
      map[key] = node
      settle(node.total_bytes)
    end

    private def unlink(parent : Node, key : String) : Nil
      map = parent.map? || return
      undo = @undo
      step = map[key]?.try { |child| Undo::ChildStep.new(map, key, child) } if undo
      removed = map.delete(key) || return
      parent.own_bytes -= Node.entry_bytes(key)
      if undo && step
        add_step(undo, step)
        settle(-(removed.total_bytes + Node.entry_bytes(key)))
      else
        settle(-(removed.release!(@slab) + Node.entry_bytes(key)))
      end
    end

    # Removes the last node of `@trail`, found at `segments`.
    private def remove_target(segments : Path) : Nil
      @trail.pop
      case segment = segments.last
      when Pathological::KeySegment then unlink(@trail.last, segment.key)
      when Pathological::IndexSegment
        list = @trail.last.list?.not_nil!
        index = resolve_index(list, segment).not_nil!
        item = list.delete_at(index)
        @undo.try { |undo| add_step(undo, Undo::RemoveStep.new(list, index, item)) }
        settle(-release_item(item))
      end
      commit
    end

    # Replaces the content of a node that has no children.
    private def replace_value(node : Node, value : String | Bytes | Int64 | Float64 | Bool | Time) : Nil
      case value
      in String
        replace_value_raw(node, value.to_slice, true)
      in Bytes
        replace_value_raw(node, value, false)
      in Int64, Float64, Bool, Time
        if undo = @undo
          add_step(undo, Undo::ContentStep.new(node, owned: true))
        elsif old = node.value.as?(SlabHandle)
          @slab.free(old)
        end
        node.value = value
        recount(node)
      end
    end

    # Replaces a leaf with raw String/Bytes, reusing the existing off-heap slab slot
    # in-place when the new payload fits in the same size class (zero alloc/free!).
    private def replace_value_raw(node : Node, data : Bytes, is_string : Bool) : Nil
      if undo = @undo
        add_step(undo, Undo::ContentStep.new(node, owned: true))
        node.value = @slab.alloc(data, is_string: is_string)
        return recount(node)
      end
      len = data.bytesize
      if (old = node.value.as?(SlabHandle)) && len > 0 && old.len > 0 && old.size_class != SlabAllocator::LARGE_CLASS
        new_sc = @slab.class_for_bytes(len)
        if new_sc == old.size_class
          data.copy_to(old.ptr, len)
          node.value = SlabHandle.new(old.ptr, len.to_u32, old.size_class, is_string)
          return
        end
      end
      if old = node.value.as?(SlabHandle)
        @slab.free(old)
      end
      node.value = @slab.alloc(data, is_string: is_string)
      recount(node)
    end

    # Updates the accounting after the content of a node without children changed.
    private def recount(node : Node) : Nil
      grow(node, node.compute_own_bytes - node.own_bytes)
    end

    private def grow(node : Node, delta : Int64) : Nil
      node.own_bytes += delta
      settle(delta)
    end

    # `depth` is that of the node, and `mark` is about it if this can be undone.
    private def merge_into(node : Node, value : Value, now : Time, version : UInt64, depth : Int32, mark : Int32) : Nil
      undo = @undo
      undo.try(&.preserve(node))
      map = node.map?
      if map && value.is_a?(Hash(String, Value))
        value.each do |key, item|
          next if item.nil?
          existing = map[key]?
          if existing && !existing.expired?(now)
            merge_into(existing, item, now, version, depth + 1, undo ? undo.mark_below(mark, key) : 0)
          else
            # The last mark can be about something in another child, which leads here just as well.
            put_child(node, map, key, Node.from_value(item, @slab, version), depth)
          end
        end
      else
        if undo
          add_step(undo, Undo::ContentStep.new(node, owned: true), depth)
          settle(-node.total_bytes)
        else
          settle(-node.release!(@slab))
        end
        node.value = Node.from_value(value, @slab, version).value
        node.own_bytes = node.compute_own_bytes
        settle(node.total_bytes)
      end
      node.version = version
    end

    private def settle(delta : Int64) : Nil
      @used_bytes += delta
      @budget.add(delta)
    end

    # Makes sure the sweep looks at `node` no later than it expires.
    private def schedule(node : Node, segments : Path) : Nil
      @has_idle_ttl.set(true, :release) if node.idle_ttl_ms
      at = node.expires_at || return
      if segments.any?(Pathological::IndexSegment)
        hides = @hides
        # With an idle expiry, this can be put off again and again.
        last = node.idle_ttl_ms ? Time::UNIX_EPOCH + 200_000.days : at
        @hides = hides ? {Math.min(hides[0], at), Math.max(hides[1], last)} : {at, last}
      end
      if undo = @undo
        # Whether it stays is only known at the end.
        undo.reminders << {node, segments}
        return
      end
      queued = node.queued_at
      return if queued && queued <= at
      node.queued_at = at
      heap = heap_for(segments)
      if heap.same?(@guarded)
        @guarded_check = drop_stale_reminders(heap) if heap.size >= @guarded_check
      elsif heap.size >= @heap_check
        @heap_check = drop_stale_reminders(heap)
      end
      heap.push(at, segments)
      count_bookkeeping
    end

    # Reminders of nodes that are gone would otherwise stay until their time has come. Returns at which
    # size to do this again.
    private def drop_stale_reminders(heap : ExpiryHeap) : Int32
      heap.select! do |entry|
        node = @root.as(Node?)
        entry.segments.each { |segment| node = node.try { |parent| stored_child(parent, segment) } }
        node.try(&.queued_at) == entry.at
      end
      Math.max(64, heap.size * 2)
    end

    # The same for ownership roots that are gone.
    private def drop_stale_accesses : Nil
      @access.select! { |key, _| !!Paths.parse(key).reduce(@root.as(Node?)) { |node, segment| node.try { |parent| stored_child(parent, segment) } } }
      @access_check = Math.max(64, @access.size * 2)
    end

    # What a reminder and the note of an access take.
    REMINDER_BYTES = 192_i64
    ACCESS_BYTES   = 112_i64

    # Counts towards the memory limit, but isn't part of the data.
    private def count_bookkeeping : Nil
      bytes = REMINDER_BYTES * (@heap.size + @guarded.size) + ACCESS_BYTES * @access.size
      return if bytes == @bookkeeping
      @budget.add(bytes - @bookkeeping)
      @bookkeeping = bytes
    end

    private def schedule_all(node : Node, path : Path) : Nil
      schedule(node, path.dup) unless path.empty?
      case v = node.value
      when MapData
        v.each do |key, child|
          path.push(Pathological::KeySegment.new(key))
          schedule_all(child, path)
          path.pop
        end
      when ListData
        v.each_with_index do |child, index|
          path.push(Pathological::IndexSegment.new(index))
          schedule_all(child, path)
          path.pop
        end
      end
    end

    private def track_access(owner_key : String?, now : Time) : Nil
      return unless owner_key && @budget.track_access?
      drop_stale_accesses if @access.delete(owner_key).nil? && @access.size >= @access_check
      @access[owner_key] = now
      count_bookkeeping
    end

    private def clear_data : Nil
      @root = Node.new_map(version: @version)
      # A slot that this node no longer has gets no write that would replace this, and all of the old
      # data would stay in memory.
      @trail.clear
      @budget.add(-@used_bytes)
      @used_bytes = 0_i64
      forget_all
    end

    # Frees all there is outside of the tree, which has to be empty.
    private def forget_all : Nil
      @heap.clear
      @guarded.clear
      @slab.reset!
      @access.clear
      @has_idle_ttl.set(false, :release)
      count_bookkeeping
    end
  end
end
