require "tremula/types"
require "tremula/errors"

module Tremula
  module Data
    # Monotonic stream entry identifier: (timestamp_ms, seq).
    # Comparable and formatted as "<timestamp_ms>-<seq>".
    struct StreamId
      include Comparable(StreamId)

      getter timestamp_ms : Int64
      getter seq : UInt32

      MIN = new(0_i64, 0_u32)
      MAX = new(Int64::MAX, UInt32::MAX)

      def initialize(@timestamp_ms : Int64, @seq : UInt32 = 0_u32)
      end

      def <=>(other : StreamId) : Int32
        cmp = @timestamp_ms <=> other.timestamp_ms
        cmp != 0 ? cmp : (@seq <=> other.seq)
      end

      def to_s(io : IO) : Nil
        io << @timestamp_ms << '-' << @seq
      end

      def self.parse(str : String) : StreamId
        return MIN if str == "-" || str == "0" || str == "0-0"
        return MAX if str == "+"
        parts = str.split('-', 2)
        ts = parts[0].to_i64? || raise ClientError.new("ERR", "Invalid stream ID: #{str.inspect}")
        seq = parts.size > 1 ? (parts[1].to_u32? || raise ClientError.new("ERR", "Invalid stream ID sequence: #{str.inspect}")) : 0_u32
        new(ts, seq)
      end
    end

    struct StreamEntry
      getter id : StreamId
      getter payload : Value
      getter approx_bytes : Int64

      def initialize(@id : StreamId, @payload : Value)
        # ValueHelpers.estimate_bytes already accounts for the 32-byte Value slot;
        # StreamEntry adds StreamId (16B) + approx_bytes (8B) = 24B inline in Deque.
        @approx_bytes = 24_i64 + ValueHelpers.estimate_bytes(@payload)
      end

      def to_value : Hash(String, Value)
        h = Hash(String, Value).new(initial_capacity: 2)
        h["id"] = @id.to_s
        h["payload"] = @payload
        h
      end
    end

    struct PendingEntry
      getter id : StreamId
      getter consumer : String
      getter delivered_at : Time
      getter deliveries : Int32

      def initialize(@id : StreamId, @consumer : String, @delivered_at : Time, @deliveries : Int32 = 1)
      end
    end

    class ConsumerGroup
      getter name : String
      property last_delivered_id : StreamId
      getter pending : Hash(StreamId, PendingEntry)

      def initialize(@name : String, @last_delivered_id : StreamId = StreamId::MIN, @pending = Hash(StreamId, PendingEntry).new)
      end

      def dup : ConsumerGroup
        ConsumerGroup.new(@name, @last_delivered_id, @pending.dup)
      end
    end

    # Append-only structured log supporting bounded retention (max_len / max_age_ms)
    # and competing consumer groups.
    class StreamData
      getter entries : Deque(StreamEntry)
      getter last_id : StreamId
      property max_len : Int64?
      property max_age_ms : Int64?
      property groups : Hash(String, ConsumerGroup)
      # What the entries take.
      @approx_bytes : Int64
      # What an entry that a consumer hasn't acknowledged takes.
      PENDING_BYTES = 128_i64

      def initialize(@max_len : Int64? = nil, @max_age_ms : Int64? = nil)
        @entries = Deque(StreamEntry).new
        @last_id = StreamId::MIN
        @groups = Hash(String, ConsumerGroup).new
        @approx_bytes = 96_i64
      end

      def approx_bytes : Int64
        @approx_bytes + @groups.each_value.sum(0_i64) { |group| PENDING_BYTES * (1 + group.pending.size) }
      end

      def size : Int64
        @entries.size.to_i64
      end

      def empty? : Bool
        @entries.empty?
      end

      def append(
        payload : Value,
        id : StreamId? = nil,
        max_len : Int64? = nil,
        max_age_ms : Int64? = nil,
        now : Time = Time.utc,
        change : Change? = nil,
      ) : StreamEntry
        now_ms = now.to_unix_ms
        entry_id = if explicit = id
                     if explicit <= @last_id
                       raise ClientError.new("ERR", "Stream ID #{explicit} must be greater than last ID #{@last_id}")
                     end
                     explicit
                   else
                     if now_ms > @last_id.timestamp_ms
                       StreamId.new(now_ms, 0_u32)
                     elsif now_ms == @last_id.timestamp_ms
                       StreamId.new(now_ms, @last_id.seq + 1_u32)
                     else
                       # Clock went backwards: stay monotonic
                       StreamId.new(@last_id.timestamp_ms, @last_id.seq + 1_u32)
                     end
                   end

        effective_max_len = max_len || @max_len
        effective_max_age = max_age_ms || @max_age_ms
        cutoff_ms = validate_trim!(effective_max_len, effective_max_age, now)

        entry = StreamEntry.new(entry_id, payload)
        @entries << entry
        @last_id = entry_id
        @approx_bytes += entry.approx_bytes

        change.try(&.added = entry)
        apply_trim!(effective_max_len, cutoff_ms, change)

        entry
      end

      def trim!(max_len : Int64? = nil, max_age_ms : Int64? = nil, now : Time = Time.utc, change : Change? = nil) : Int64
        cutoff_ms = validate_trim!(max_len, max_age_ms, now)
        apply_trim!(max_len, cutoff_ms, change)
      end

      # What an `append` or `trim!` has done, so that it can be taken back and repeated.
      class Change
        property added : StreamEntry?
        getter removed = Array(StreamEntry).new
        getter last_id : StreamId
        getter bytes : Int64

        def initialize(stream : StreamData)
          @last_id = stream.last_id
          @bytes = stream.entry_bytes
        end
      end

      # :nodoc:
      def entry_bytes : Int64
        @approx_bytes
      end

      def take_back(change : Change) : Nil
        change.removed.reverse_each { |entry| @entries.unshift(entry) }
        @entries.pop if change.added
        @last_id = change.last_id
        @approx_bytes = change.bytes
      end

      def repeat(change : Change) : Nil
        if entry = change.added
          @entries << entry
          @last_id = entry.id
          @approx_bytes += entry.approx_bytes
        end
        change.removed.each do |entry|
          @entries.shift
          @approx_bytes = Math.max(96_i64, @approx_bytes - entry.approx_bytes)
        end
      end

      private def validate_trim!(max_len : Int64?, max_age_ms : Int64?, now : Time) : Int64?
        if cap = max_len
          raise ClientError.new("BADREQUEST", "max_len must be >= 0") if cap < 0
        end
        if age = max_age_ms
          raise ClientError.new("BADREQUEST", "max_age_ms must be >= 0") if age < 0
          return (now.to_unix_ms.to_i128 - age.to_i128).clamp(Int64::MIN.to_i128, Int64::MAX.to_i128).to_i64
        end
        nil
      end

      private def apply_trim!(max_len : Int64?, cutoff_ms : Int64?, change : Change? = nil) : Int64
        removed = 0_i64

        if cutoff = cutoff_ms
          while !@entries.empty? && @entries.first.id.timestamp_ms < cutoff
            e = @entries.shift
            change.try(&.removed.<<(e))
            @approx_bytes = Math.max(96_i64, @approx_bytes - e.approx_bytes)
            removed += 1
          end
        end

        if cap = max_len
          while @entries.size > cap
            e = @entries.shift
            change.try(&.removed.<<(e))
            @approx_bytes = Math.max(96_i64, @approx_bytes - e.approx_bytes)
            removed += 1
          end
        end

        removed
      end

      def range(start_id : StreamId = StreamId::MIN, end_id : StreamId = StreamId::MAX, count : Int32? = nil) : Array(StreamEntry)
        return Array(StreamEntry).new if @entries.empty? || start_id > end_id || (count && count <= 0)
        idx = lower_bound_id(start_id)
        result = Array(StreamEntry).new
        while idx < @entries.size
          entry = @entries[idx]
          break if entry.id > end_id
          result << entry
          break if count && result.size >= count
          idx += 1
        end
        result
      end

      def after(after_id : StreamId, count : Int32? = nil) : Array(StreamEntry)
        return Array(StreamEntry).new if @entries.empty? || (count && count <= 0)
        idx = upper_bound_id(after_id)
        result = Array(StreamEntry).new
        while idx < @entries.size
          result << @entries[idx]
          break if count && result.size >= count
          idx += 1
        end
        result
      end

      private def lower_bound_id(target : StreamId) : Int32
        lo = 0
        hi = @entries.size
        while lo < hi
          mid = (lo + hi) // 2
          if @entries[mid].id < target
            lo = mid + 1
          else
            hi = mid
          end
        end
        lo
      end

      private def upper_bound_id(target : StreamId) : Int32
        lo = 0
        hi = @entries.size
        while lo < hi
          mid = (lo + hi) // 2
          if @entries[mid].id <= target
            lo = mid + 1
          else
            hi = mid
          end
        end
        lo
      end

      # --- Consumer Groups ---

      def create_group(name : String, start_from : String = "$") : ConsumerGroup
        if @groups.has_key?(name)
          raise ClientError.new("BUSYGROUP", "Consumer group '#{name}' already exists")
        end
        cursor = start_from == "$" ? @last_id : StreamId.parse(start_from)
        group = ConsumerGroup.new(name, cursor)
        @groups[name] = group
        group
      end

      def read_group(group_name : String, consumer : String, count : Int32 = 10, now : Time = Time.utc) : Array(StreamEntry)
        group = @groups[group_name]? || raise ClientError.new("NOGROUP", "Consumer group '#{group_name}' does not exist")
        entries = after(group.last_delivered_id, count: count)
        entries.each do |entry|
          group.last_delivered_id = entry.id
          group.pending[entry.id] = PendingEntry.new(entry.id, consumer, now)
        end
        entries
      end

      def ack(group_name : String, ids : Array(StreamId)) : Int64
        group = @groups[group_name]? || raise ClientError.new("NOGROUP", "Consumer group '#{group_name}' does not exist")
        acked = 0_i64
        ids.each do |id|
          acked += 1 if group.pending.delete(id)
        end
        acked
      end

      def pending_entries(group_name : String, consumer : String? = nil) : Array(PendingEntry)
        group = @groups[group_name]? || raise ClientError.new("NOGROUP", "Consumer group '#{group_name}' does not exist")
        if consumer
          group.pending.values.select { |p| p.consumer == consumer }
        else
          group.pending.values
        end
      end

      def to_value : Hash(String, Value)
        h = Hash(String, Value).new(initial_capacity: 4)
        h["length"] = size
        h["last_id"] = @last_id.to_s
        h["entries"] = @entries.map { |e| e.to_value.as(Value) }
        h
      end

      # Snapshot serialization helpers
      def to_snapshot : Hash(String, Value)
        h = Hash(String, Value).new
        h["last_id"] = @last_id.to_s
        h["max_len"] = @max_len
        h["max_age_ms"] = @max_age_ms
        h["entries"] = @entries.map { |e| e.to_value.as(Value) }
        groups_val = Hash(String, Value).new
        @groups.each do |name, g|
          gm = Hash(String, Value).new
          gm["last_delivered_id"] = g.last_delivered_id.to_s
          gm["pending"] = g.pending.values.map do |entry|
            [entry.id.to_s, entry.consumer, entry.delivered_at, entry.deliveries.to_i64] of Value
          end.map(&.as(Value))
          groups_val[name] = gm
        end
        h["groups"] = groups_val
        h
      end

      def self.from_snapshot(data : Hash(String, Value)) : StreamData
        max_len = ValueHelpers.as_int64(data["max_len"]?)
        max_age = ValueHelpers.as_int64(data["max_age_ms"]?)
        stream = new(max_len: max_len, max_age_ms: max_age)

        # Entries are not added with `append`: loading must not trim or depend on the time.
        data["entries"]?.as?(Array(Value)).try &.each do |item|
          entry = item.as(Hash(String, Value))
          stream.restore_entry(StreamEntry.new(StreamId.parse(entry["id"].as(String)), entry["payload"]?))
        end
        data["last_id"]?.as?(String).try { |id| stream.restore_last_id(StreamId.parse(id)) }

        data["groups"]?.as?(Hash(String, Value)).try &.each do |name, raw|
          saved = raw.as(Hash(String, Value))
          group = ConsumerGroup.new(name, StreamId.parse(saved["last_delivered_id"].as(String)))
          saved["pending"]?.as?(Array(Value)).try &.each do |item|
            id, consumer, delivered_at, deliveries = item.as(Array(Value))
            id = StreamId.parse(id.as(String))
            group.pending[id] = PendingEntry.new(id, consumer.as(String), delivered_at.as(Time), deliveries.as(Int64).to_i32)
          end
          stream.groups[name] = group
        end

        stream
      end

      protected def restore_entry(entry : StreamEntry) : Nil
        @entries << entry
        @last_id = entry.id
        @approx_bytes += entry.approx_bytes
      end

      protected def restore_last_id(@last_id : StreamId) : Nil
      end
    end
  end
end
