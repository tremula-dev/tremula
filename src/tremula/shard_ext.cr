require "./shard"

module Tremula
  # Operations on collections. Each finds or creates a collection of its type at a path,
  # and changes it in a way that either fails before changing anything or succeeds.
  class Shard
    # Runs the block with the collection at `segments`, creating it with `fresh` if it is
    # absent. The block may set `changed` to false, and `grown` to the bytes added if
    # finding that out afterwards would be slow.
    private macro change(type, label, fresh, &block)
      synchronize do
        validate_concrete_path!(segments)
        track_access(owner_key, now)
        changed = true
        grown = nil.as(Int64?)
        if trace(segments, now)
          %node = @trail.last
          {{ block.args.first }} = %node.value.as?({{ type }}) || raise wrong_type(%node, {{ label }})
          %result = begin
            {{ block.body }}
          end
          if changed
            grown ? grow(%node, grown) : recount(%node)
            commit
          end
          %result
        else
          # The block runs before anything is created, because it may raise.
          @trail.pop if @trail.size > segments.size
          check_creatable!(segments)
          {{ block.args.first }} = {{ fresh }}
          %result = begin
            {{ block.body }}
          end
          put(segments, now) { |version| Node.new({{ block.args.first }}, version: version) }
          %result
        end
      end
    end

    # Like `change`, but returns `absent` if there is nothing at `segments`.
    private macro change_existing(type, label, absent, &block)
      synchronize do
        validate_concrete_path!(segments)
        if trace(segments, now)
          %node = @trail.last
          {{ block.args.first }} = %node.value.as?({{ type }}) || raise wrong_type(%node, {{ label }})
          changed = true
          grown = nil.as(Int64?)
          %result = begin
            {{ block.body }}
          end
          if changed
            grown ? grow(%node, grown) : recount(%node)
            commit
          end
          %result
        else
          {{ absent }}
        end
      end
    end

    # Runs the block with the collection at `segments` without changing it.
    private macro view(type, label, absent, &block)
      validate_concrete_path!(segments)
      read(segments, now) do |%node|
        if %node
          {{ block.args.first }} = %node.value.as?({{ type }}) || raise wrong_type(%node, {{ label }})
          {{ block.body }}
        else
          {{ absent }}
        end
      end
    end

    # The collection's node, unless it is about to be created.
    private def existing_target(segments : Path) : Node?
      @trail.last if @trail.size > segments.size
    end

    # --- Lists ---

    def list_push(segments : Path, values : Array(Value), left : Bool, owner_key : String? = nil, now : Time = Time.utc) : Int64
      raise ClientError.new("BADREQUEST", "null cannot be stored") if values.any?(Nil)
      change(ListData, "a list", ListData.new) do |list|
        items = Array(Node).new(@undo ? values.size : 0)
        values.each do |value|
          item = Node.from_value(value, @slab, @version + 1)
          left ? list.unshift(item) : list.push(item)
          # The items of a new list are accounted for, and freed, together with it.
          next unless @trail.size > segments.size
          settle(item.total_bytes)
          items << item if @undo
        end
        @undo.try do |undo|
          undo.fresh.concat(items)
          add_step(undo, Undo::PushStep.new(list, items, left)) unless items.empty?
        end
        list.size.to_i64
      end
    end

    def list_pop(segments : Path, left : Bool, now : Time = Time.utc) : Value
      change_existing(ListData, "a list", nil) do |list|
        if item = left ? list.shift? : list.pop?
          @undo.try { |undo| add_step(undo, Undo::RemoveStep.new(list, left ? 0 : list.size, item)) }
          value = item.to_value(now)
          settle(-release_item(item))
          value
        else
          changed = false
          nil
        end
      end
    end

    def list_range(segments : Path, start_idx : Int64, stop_idx : Int64, now : Time = Time.utc) : Array(Value)
      view(ListData, "a list", Array(Value).new) do |list|
        size = list.size.to_i64
        first = Math.max(0_i64, start_idx < 0 ? size + start_idx : start_idx)
        last = Math.min(size - 1, stop_idx < 0 ? size + stop_idx : stop_idx)
        result = Array(Value).new
        first.upto(last) { |i| result << list[i].to_value(now) }
        result
      end
    end

    def list_len(segments : Path, now : Time = Time.utc) : Int64
      view(ListData, "a list", 0_i64, &.size.to_i64)
    end

    # --- Sets ---

    def set_add(segments : Path, members : Array(Value), owner_key : String? = nil, now : Time = Time.utc) : Int64
      members.each { |member| check_member(member) }
      change(SetData, "a set", SetData.new) do |set|
        added = add_members(existing_target(segments), set, members)
        changed = !added.empty?
        grown = added.sum(0_i64) { |member| Node.member_bytes(member) }
        added.size.to_i64
      end
    end

    def set_rem(segments : Path, members : Array(Value), now : Time = Time.utc) : Int64
      change_existing(SetData, "a set", 0_i64) do |set|
        removed = remove_members(set, members)
        changed = !removed.empty?
        grown = -removed.sum(0_i64) { |member| Node.member_bytes(member) }
        removed.size.to_i64
      end
    end

    def set_members(segments : Path, now : Time = Time.utc) : Set(Value)
      view(SetData, "a set", Set(Value).new, &.dup)
    end

    def set_is_member?(segments : Path, member : Value, now : Time = Time.utc) : Bool
      view(SetData, "a set", false, &.includes?(member))
    end

    def set_card(segments : Path, now : Time = Time.utc) : Int64
      view(SetData, "a set", 0_i64, &.size.to_i64)
    end

    # --- Streams ---

    def stream_add(
      segments : Path,
      payload : Value,
      id : Data::StreamId? = nil,
      max_len : Int64? = nil,
      max_age_ms : Int64? = nil,
      owner_key : String? = nil,
      now : Time = Time.utc,
    ) : Data::StreamEntry
      change(Data::StreamData, "a stream", Data::StreamData.new(max_len: max_len, max_age_ms: max_age_ms)) do |stream|
        append(stream, payload, id, max_len, max_age_ms, now)
      end
    end

    private def append(stream : Data::StreamData, payload : Value, id : Data::StreamId?, max_len : Int64?, max_age_ms : Int64?, now : Time) : Data::StreamEntry
      undo = @undo || return stream.append(payload, id: id, max_len: max_len, max_age_ms: max_age_ms, now: now)
      change = Data::StreamData::Change.new(stream)
      entry = stream.append(payload, id: id, max_len: max_len, max_age_ms: max_age_ms, now: now, change: change)
      add_step(undo, Undo::StreamStep.new(stream, change))
      entry
    end

    # Zero-parse dotted fast path for `stream.add` when the stream node already exists.
    def stream_add_dotted(
      dp : DottedPath | Pathological::EncodedPath,
      depth : Int32,
      payload : Value,
      max_len : Int64? = nil,
      max_age_ms : Int64? = nil,
      now : Time = Time.utc,
    ) : Data::StreamEntry
      synchronize do
        now = clamp(now)
        if trace_dotted(dp, now)
          node = @trail.last
          stream = node.value.as?(Data::StreamData) || raise wrong_type(node, "a stream")
          entry = append(stream, payload, nil, max_len, max_age_ms, now)
          recount(node)
          commit
          track_access(dp.prefix_string(depth), now) if @budget.track_access?
          return entry
        end
        stream_add(dp.to_segments, payload, max_len: max_len, max_age_ms: max_age_ms, owner_key: dp.prefix_string(depth), now: now)
      end
    end

    def stream_range(
      segments : Path,
      start_id : Data::StreamId = Data::StreamId::MIN,
      end_id : Data::StreamId = Data::StreamId::MAX,
      count : Int32? = nil,
      now : Time = Time.utc,
    ) : Array(Data::StreamEntry)
      view(Data::StreamData, "a stream", Array(Data::StreamEntry).new) { |stream| stream.range(start_id, end_id, count) }
    end

    def stream_after(segments : Path, after_id : Data::StreamId, count : Int32? = nil, now : Time = Time.utc) : Array(Data::StreamEntry)
      view(Data::StreamData, "a stream", Array(Data::StreamEntry).new) { |stream| stream.after(after_id, count) }
    end

    def stream_len(segments : Path, now : Time = Time.utc) : Int64
      view(Data::StreamData, "a stream", 0_i64, &.size)
    end

    def stream_trim(segments : Path, max_len : Int64? = nil, max_age_ms : Int64? = nil, now : Time = Time.utc) : Int64
      change_existing(Data::StreamData, "a stream", 0_i64) do |stream|
        change = Data::StreamData::Change.new(stream) if @undo
        removed = stream.trim!(max_len: max_len, max_age_ms: max_age_ms, now: now, change: change)
        @undo.try { |undo| add_step(undo, Undo::StreamStep.new(stream, change)) if change }
        changed = removed > 0
        removed
      end
    end

    def stream_group_create(
      segments : Path,
      group : String,
      start_from : String = "$",
      mkstream : Bool = true,
      owner_key : String? = nil,
      now : Time = Time.utc,
    ) : Bool
      fresh = -> { mkstream ? Data::StreamData.new : raise ClientError.new("ERR", "Stream does not exist") }
      change(Data::StreamData, "a stream", fresh.call) do |stream|
        create_group(stream, group, start_from)
        true
      end
    end

    def stream_group_read(segments : Path, group : String, consumer : String, count : Int32 = 10, now : Time = Time.utc) : Array(Data::StreamEntry)
      change_existing(Data::StreamData, "a stream", raise ClientError.new("NOGROUP", "Stream does not exist")) do |stream|
        entries = deliver(stream, group, consumer, count, now)
        changed = !entries.empty?
        entries
      end
    end

    def stream_group_ack(segments : Path, group : String, ids : Array(Data::StreamId), now : Time = Time.utc) : Int64
      change_existing(Data::StreamData, "a stream", 0_i64) do |stream|
        acked = acknowledge(stream, group, ids)
        changed = acked > 0
        acked
      end
    end

    def stream_group_pending(segments : Path, group : String, consumer : String? = nil, now : Time = Time.utc) : Array(Data::PendingEntry)
      view(Data::StreamData, "a stream", Array(Data::PendingEntry).new) { |stream| stream.pending_entries(group, consumer) }
    end

    # --- Sorted sets ---

    def zset_add(segments : Path, entries : Array({Value, Float64}), owner_key : String? = nil, now : Time = Time.utc) : Int64
      entries.each { |member, _| check_member(member) }
      change(Data::SortedSetData, "a sorted set", Data::SortedSetData.new) do |zset|
        preserve_scores(zset, entries.map(&.[0])) do
          entries.count { |member, score| zset.add(member, score) }.to_i64
        end
      end
    end

    # What isn't equal to itself could never be found again, and so not be removed or undone either.
    private def check_member(member : Value) : Nil
      return unless member.is_a?(Float64 | Array(Value) | Hash(String, Value) | Set(Value))
      raise ClientError.new("BADREQUEST", "NaN can't be a member") unless member == member
    end

    # Has to be given all members whose score the block changes.
    private def preserve_scores(zset : Data::SortedSetData, members : Array(Value), & : -> T) : T forall T
      undo = @undo || return yield
      # The same member can be there twice.
      seen = Set(Value).new
      members = members.select { |member| seen.add?(member) }.map { |member| zset.stored(member) }
      before = members.map { |member| zset.score(member) }
      result = yield
      add_step(undo, Undo::ScoresStep.new(zset, members.map_with_index { |member, i| Undo::Score.new(member, before[i], zset.score(member)) }))
      result
    end

    def zset_rem(segments : Path, members : Array(Value), now : Time = Time.utc) : Int64
      change_existing(Data::SortedSetData, "a sorted set", 0_i64) do |zset|
        removed = preserve_scores(zset, members) { members.count { |member| zset.remove(member) }.to_i64 }
        changed = removed > 0
        removed
      end
    end

    def zset_incr(segments : Path, member : Value, delta : Float64, owner_key : String? = nil, now : Time = Time.utc) : Float64
      check_member(member)
      change(Data::SortedSetData, "a sorted set", Data::SortedSetData.new) do |zset|
        raise ClientError.new("ERR", "The score would not be a number") if ((zset.score(member) || 0.0) + delta).nan?
        preserve_scores(zset, [member] of Value) { zset.incr_by(member, delta) }
      end
    end

    def zset_pop(segments : Path, max : Bool = false, count : Int32 = 1, now : Time = Time.utc) : Array(Data::SortedSetData::Item)
      change_existing(Data::SortedSetData, "a sorted set", Array(Data::SortedSetData::Item).new) do |zset|
        items = max ? zset.pop_max(count) : zset.pop_min(count)
        @undo.try { |undo| add_step(undo, Undo::ScoresStep.new(zset, items.map { |item| Undo::Score.new(item.member, item.score, nil) })) }
        changed = !items.empty?
        items
      end
    end

    def zset_score(segments : Path, member : Value, now : Time = Time.utc) : Float64?
      view(Data::SortedSetData, "a sorted set", nil) { |zset| zset.score(member) }
    end

    def zset_rank(segments : Path, member : Value, reverse : Bool = false, now : Time = Time.utc) : Int64?
      view(Data::SortedSetData, "a sorted set", nil) { |zset| zset.rank(member, reverse) }
    end

    def zset_range(
      segments : Path,
      start_idx : Int64 = 0_i64,
      stop_idx : Int64 = -1_i64,
      reverse : Bool = false,
      now : Time = Time.utc,
    ) : Array(Data::SortedSetData::Item)
      view(Data::SortedSetData, "a sorted set", Array(Data::SortedSetData::Item).new) { |zset| zset.range(start_idx, stop_idx, reverse) }
    end

    def zset_range_by_score(
      segments : Path,
      min : Float64,
      max : Float64,
      limit : Int32? = nil,
      reverse : Bool = false,
      now : Time = Time.utc,
    ) : Array(Data::SortedSetData::Item)
      view(Data::SortedSetData, "a sorted set", Array(Data::SortedSetData::Item).new) { |zset| zset.range_by_score(min, max, limit, reverse) }
    end

    def zset_card(segments : Path, now : Time = Time.utc) : Int64
      view(Data::SortedSetData, "a sorted set", 0_i64, &.size)
    end

    # --- Bloom filters ---

    def bloom_add(
      segments : Path,
      items : Array(Value),
      capacity : Int64 = Data::BloomFilterData::DEFAULT_CAPACITY,
      error_rate : Float64 = Data::BloomFilterData::DEFAULT_ERROR_RATE,
      owner_key : String? = nil,
      now : Time = Time.utc,
    ) : Int64
      change(Data::BloomFilterData, "a Bloom filter", Data::BloomFilterData.create(capacity, error_rate)) do |filter|
        added = add_items(filter, items)
        changed = added > 0
        added
      end
    end

    def bloom_exists?(segments : Path, item : Value, now : Time = Time.utc) : Bool
      view(Data::BloomFilterData, "a Bloom filter", false) { |filter| filter.exists?(item) }
    end

    def bloom_info(segments : Path, now : Time = Time.utc) : Hash(String, Value)?
      view(Data::BloomFilterData, "a Bloom filter", nil, &.to_value)
    end

    # --- HyperLogLogs ---

    def hll_add(segments : Path, items : Array(Value), owner_key : String? = nil, now : Time = Time.utc) : Bool
      change(Data::HyperLogLogData, "a HyperLogLog", Data::HyperLogLogData.new) do |hll|
        changed = add_items(existing_target(segments), hll, items)
      end
    end

    def hll_count(segments : Path, now : Time = Time.utc) : Int64
      view(Data::HyperLogLogData, "a HyperLogLog", 0_i64, &.count)
    end

    def hll_snapshot(segments : Path, now : Time = Time.utc) : Data::HyperLogLogData?
      view(Data::HyperLogLogData, "a HyperLogLog", nil) { |hll| Data::HyperLogLogData.from_snapshot(hll.to_snapshot) }
    end

    def hll_merge_into(segments : Path, sources : Array(Data::HyperLogLogData), owner_key : String? = nil, now : Time = Time.utc) : Int64
      change(Data::HyperLogLogData, "a HyperLogLog", Data::HyperLogLogData.new) do |hll|
        merged = writable_copy(existing_target(segments), hll)
        sources.each { |source| merged.merge!(source) }
        merged.count
      end
    end

    # --- Time series ---

    def ts_add(
      segments : Path,
      value : Float64,
      timestamp_ms : Int64? = nil,
      max_age_ms : Int64? = nil,
      max_len : Int64? = nil,
      owner_key : String? = nil,
      now : Time = Time.utc,
    ) : Data::TimeSeriesData::Sample
      change(Data::TimeSeriesData, "a time series", Data::TimeSeriesData.new(max_age_ms: max_age_ms, max_len: max_len)) do |series|
        change = Data::TimeSeriesData::Change.new if @undo
        sample = series.add(value, timestamp_ms: timestamp_ms, max_age_ms: max_age_ms, max_len: max_len, now: now, change: change)
        @undo.try { |undo| add_step(undo, Undo::SeriesStep.new(series, change)) if change }
        sample
      end
    end

    def ts_range(segments : Path, from_ms : Int64 = Int64::MIN, to_ms : Int64 = Int64::MAX, now : Time = Time.utc) : Array(Data::TimeSeriesData::Sample)
      view(Data::TimeSeriesData, "a time series", Array(Data::TimeSeriesData::Sample).new) { |series| series.range(from_ms, to_ms) }
    end

    def ts_latest(segments : Path, now : Time = Time.utc) : Data::TimeSeriesData::Sample?
      view(Data::TimeSeriesData, "a time series", nil, &.latest)
    end

    def ts_aggregate(
      segments : Path,
      agg : String,
      bucket_ms : Int64,
      from_ms : Int64 = Int64::MIN,
      to_ms : Int64 = Int64::MAX,
      now : Time = Time.utc,
    ) : Array(Data::TimeSeriesData::Sample)
      view(Data::TimeSeriesData, "a time series", Array(Data::TimeSeriesData::Sample).new) { |series| series.aggregate(agg, bucket_ms, from_ms, to_ms) }
    end

    def ts_len(segments : Path, now : Time = Time.utc) : Int64
      view(Data::TimeSeriesData, "a time series", 0_i64, &.size)
    end

    # --- Bitmaps, which are ordinary byte strings ---

    def bit_get(segments : Path, offset : Int64, now : Time = Time.utc) : Int64
      Data::Bitmap.get_bit(get_bytes(segments, now), offset)
    end

    def bit_set(segments : Path, offset : Int64, value : Int64, owner_key : String? = nil, now : Time = Time.utc) : Int64
      synchronize do
        validate_concrete_path!(segments)
        track_access(owner_key, now)
        node = trace(segments, now) ? @trail.last : nil
        if node && (handle = node.value.as?(SlabHandle)) && !handle.is_string? && 0 <= offset < handle.len.to_i64 * 8
          old_bit = set_bit_in_place(node, handle, offset, value)
          commit
          return old_bit
        end
        bytes, old_bit = Data::Bitmap.set_bit(node ? bytes_of(node) : Bytes.empty, offset, value)
        if node
          replace_large(node, bytes)
          commit
        else
          put(segments, now) { |version| Node.from_value(bytes, @slab, version) }
          @undo.try { |undo| stored_node(segments).try { |fresh| undo.own(fresh) } }
        end
        old_bit
      end
    end

    private def set_bit_in_place(node : Node, handle : SlabHandle, offset : Int64, value : Int64) : Int64
      byte = handle.ptr + (offset >> 3)
      old = byte.value
      _, old_bit = Data::Bitmap.set_bit(Bytes.new(byte, 1), offset & 7, value)
      @undo.try { |undo| add_step(undo, Undo::ByteStep.new(byte, old)) unless old == byte.value || undo.own?(node) }
      old_bit
    end

    def bit_count(segments : Path, start_byte : Int64 = 0_i64, end_byte : Int64 = -1_i64, now : Time = Time.utc) : Int64
      Data::Bitmap.bit_count(get_bytes(segments, now), start_byte, end_byte)
    end

    def get_bytes(segments : Path, now : Time = Time.utc) : Bytes
      validate_concrete_path!(segments)
      read(segments, now) { |node, _| node ? bytes_of(node) : Bytes.empty }
    end

    private def bytes_of(node : Node) : Bytes
      handle = node.value.as?(SlabHandle) || raise wrong_type(node, "bytes")
      handle.to_bytes_view.dup
    end
  end
end
