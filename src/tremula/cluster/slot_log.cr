require "tremula/types"
require "tremula/cluster/write_id"

module Tremula
  module Cluster
    # A write of a slot, as recorded by the primary of `term`. Repeating the entries in
    # order leads to the same data. If two copies of a slot have an entry with the same
    # sequence number and term, everything up to there is the same in both.
    record Entry, seq : Int64, term : Int64, time : Time, payload : Bytes, id : WriteId? = nil do
      OVERHEAD = 64

      def bytes : Int64
        @payload.bytesize.to_i64 + OVERHEAD + (@id.try(&.session.bytesize) || 0)
      end

      def to_value : Value
        value = [@term, @time, @payload] of Value
        @id.try { |id| value << id.to_value }
        value
      end

      def self.from_value(seq : Int64, value : Value) : Entry
        term, time, payload = fields = value.as(Array(Value))
        new(seq, term.as(Int64), time.as(Time), payload.as(Bytes), fields[3]?.try { |id| WriteId.from_value(id) })
      end
    end

    # The bytes of all logs of a node together.
    class LogBudget
      @used = Atomic(Int64).new(0_i64)

      def used : Int64
        @used.get(:relaxed)
      end

      def add(delta : Int64) : Nil
        @used.add(delta, :relaxed)
      end
    end

    # The latest writes of a slot, for replicas that are behind and for the object store.
    # Guarded by the lock of the shard.
    class SlotLog
      getter last_seq : Int64 = 0_i64
      getter last_term : Int64 = 0_i64
      getter bytes : Int64 = 0_i64
      @entries = Deque(Entry).new
      # What comes right before the first entry.
      getter start_seq : Int64 = 0_i64
      getter start_term : Int64 = 0_i64

      # Called with each new entry, and with nil when the log starts over.
      property on_change : Proc(Entry?, Nil)?

      def initialize(@budget : LogBudget = LogBudget.new)
      end

      def append(term : Int64, time : Time, payload : Bytes, id : WriteId? = nil) : Entry
        entry = Entry.new(@last_seq + 1, term, time, payload, id)
        push(entry)
        entry
      end

      def push(entry : Entry) : Nil
        raise ArgumentError.new("Entry #{entry.seq} can't follow #{@last_seq}") unless entry.seq == @last_seq + 1
        @entries << entry
        @last_seq = entry.seq
        @last_term = entry.term
        count(entry.bytes)
        @on_change.try(&.call(entry))
      end

      # The term of the entry at `seq`, or nil if that isn't known.
      def term_at(seq : Int64) : Int64?
        return @start_term if seq == @start_seq
        @entries[seq - @start_seq - 1].term if @start_seq < seq <= @last_seq
      end

      # The entries after `seq`, up to `last` and to about `max_bytes`. Nil if they
      # aren't all there any more.
      def after(seq : Int64, last : Int64 = @last_seq, max_bytes : Int64 = Int64::MAX) : Array(Entry)?
        return nil if seq < @start_seq || seq > @last_seq
        result = Array(Entry).new
        size = 0_i64
        (seq - @start_seq).to_i.upto((last - @start_seq).to_i - 1) do |index|
          entry = @entries[index]
          break if size >= max_bytes
          result << entry
          size += entry.bytes
        end
        result
      end

      # Forgets entries up to `seq`, but keeps the last `keep_bytes` of them.
      def trim(seq : Int64, keep_bytes : Int64 = 0_i64) : Nil
        while @bytes > keep_bytes && (entry = @entries.first?) && entry.seq <= seq
          @entries.shift
          @start_seq = entry.seq
          @start_term = entry.term
          count(-entry.bytes)
        end
      end

      # Starts over after an entry that isn't there.
      def reset(seq : Int64, term : Int64) : Nil
        @entries.clear
        count(-@bytes)
        @start_seq = @last_seq = seq
        @start_term = @last_term = term
        @on_change.try(&.call(nil))
      end

      private def count(delta : Int64) : Nil
        @bytes += delta
        @budget.add(delta)
      end
    end
  end
end
