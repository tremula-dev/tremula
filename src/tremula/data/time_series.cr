require "tremula/types"
require "tremula/errors"

module Tremula
  module Data
    # Compact numeric time-series node storing (timestamp_ms, Float64) samples
    # with optional retention (max_age_ms / max_len) and window aggregations.
    class TimeSeriesData
      struct Sample
        getter timestamp_ms : Int64
        getter value : Float64

        def initialize(@timestamp_ms : Int64, @value : Float64)
        end

        def to_value : Array(Value)
          [@timestamp_ms.as(Value), @value.as(Value)] of Value
        end
      end

      getter samples : Deque(Sample)
      property max_age_ms : Int64?
      property max_len : Int64?

      def initialize(@max_age_ms : Int64? = nil, @max_len : Int64? = nil)
        @samples = Deque(Sample).new
      end

      def size : Int64
        @samples.size.to_i64
      end

      def empty? : Bool
        @samples.empty?
      end

      def approx_bytes : Int64
        80_i64 + @samples.size.to_i64 * 16_i64
      end

      def add(
        value : Float64,
        timestamp_ms : Int64? = nil,
        max_age_ms : Int64? = nil,
        max_len : Int64? = nil,
        now : Time = Time.utc,
        change : Change? = nil,
      ) : Sample
        effective_max_age = max_age_ms || @max_age_ms
        effective_max_len = max_len || @max_len
        cutoff = validate_trim!(effective_max_age, effective_max_len, now)

        ts = timestamp_ms || now.to_unix_ms
        sample = Sample.new(ts, value)

        # Out-of-order samples are inserted, so that they stay sorted by time.
        index = @samples.empty? || ts > @samples.last.timestamp_ms ? @samples.size : lower_bound(ts)
        old = @samples[index]? if index < @samples.size && @samples[index].timestamp_ms == ts
        change.try(&.note(index, sample, old))
        place(index, sample, old)
        apply_trim!(cutoff, effective_max_len, change)
        sample
      end

      private def place(index : Int32, sample : Sample, old : Sample?) : Nil
        if old
          @samples[index] = sample
        elsif index == @samples.size
          @samples << sample
        else
          @samples.insert(index, sample)
        end
      end

      # What an `add` has done, so that it can be taken back and repeated.
      class Change
        getter index = 0
        getter! sample : Sample?
        getter old : Sample?
        getter removed = Array(Sample).new

        def note(@index : Int32, @sample : Sample?, @old : Sample?) : Nil
        end
      end

      def take_back(change : Change) : Nil
        change.removed.reverse_each { |sample| @samples.unshift(sample) }
        if old = change.old
          @samples[change.index] = old
        else
          @samples.delete_at(change.index)
        end
      end

      def repeat(change : Change) : Nil
        place(change.index, change.sample, change.old)
        change.removed.size.times { @samples.shift }
      end

      def latest : Sample?
        @samples.last?
      end

      def range(from_ms : Int64 = Int64::MIN, to_ms : Int64 = Int64::MAX) : Array(Sample)
        return Array(Sample).new if @samples.empty?
        start_idx = lower_bound(from_ms)
        result = Array(Sample).new
        i = start_idx
        while i < @samples.size && @samples[i].timestamp_ms <= to_ms
          result << @samples[i]
          i += 1
        end
        result
      end

      # Downsampled window aggregation: avg, min, max, sum, count, first, last.
      # Single-pass O(N) streaming over sorted samples with zero per-bucket array allocations.
      def aggregate(
        agg : String,
        bucket_ms : Int64,
        from_ms : Int64 = Int64::MIN,
        to_ms : Int64 = Int64::MAX,
      ) : Array(Sample)
        raise ClientError.new("ERR", "bucket_ms must be > 0") if bucket_ms <= 0
        op = agg.downcase
        unless op.in?("avg", "sum", "min", "max", "count", "first", "last")
          raise ClientError.new("ERR", "Unknown aggregation '#{agg}' (expected avg|min|max|sum|count|first|last)")
        end
        return Array(Sample).new if @samples.empty? || from_ms > to_ms

        i = lower_bound(from_ms)
        return Array(Sample).new if i >= @samples.size || @samples[i].timestamp_ms > to_ms

        result = Array(Sample).new
        first_s = @samples[i]
        cur_bucket = (first_s.timestamp_ms // bucket_ms) * bucket_ms
        sum = first_s.value
        min_v = first_s.value
        max_v = first_s.value
        first_v = first_s.value
        last_v = first_s.value
        count = 1_i64
        i += 1

        while i < @samples.size
          s = @samples[i]
          break if s.timestamp_ms > to_ms
          b = (s.timestamp_ms // bucket_ms) * bucket_ms
          if b != cur_bucket
            result << Sample.new(cur_bucket, reduce_bucket(op, sum, min_v, max_v, first_v, last_v, count))
            cur_bucket = b
            sum = s.value
            min_v = s.value
            max_v = s.value
            first_v = s.value
            last_v = s.value
            count = 1_i64
          else
            v = s.value
            sum += v
            min_v = v if v < min_v
            max_v = v if v > max_v
            last_v = v
            count += 1
          end
          i += 1
        end
        result << Sample.new(cur_bucket, reduce_bucket(op, sum, min_v, max_v, first_v, last_v, count))
        result
      end

      @[AlwaysInline]
      private def reduce_bucket(op : String, sum : Float64, min_v : Float64, max_v : Float64, first_v : Float64, last_v : Float64, count : Int64) : Float64
        case op
        when "avg"   then sum / count.to_f64
        when "sum"   then sum
        when "min"   then min_v
        when "max"   then max_v
        when "count" then count.to_f64
        when "first" then first_v
        else              last_v
        end
      end

      def trim!(max_age_ms : Int64? = nil, max_len : Int64? = nil, now : Time = Time.utc) : Int64
        cutoff = validate_trim!(max_age_ms, max_len, now)
        apply_trim!(cutoff, max_len)
      end

      private def validate_trim!(max_age_ms : Int64?, max_len : Int64?, now : Time) : Int64?
        if cap = max_len
          raise ClientError.new("BADREQUEST", "max_len must be >= 0") if cap < 0
        end
        if age = max_age_ms
          raise ClientError.new("BADREQUEST", "max_age_ms must be >= 0") if age < 0
          return (now.to_unix_ms.to_i128 - age.to_i128).clamp(Int64::MIN.to_i128, Int64::MAX.to_i128).to_i64
        end
        nil
      end

      private def apply_trim!(cutoff : Int64?, max_len : Int64?, change : Change? = nil) : Int64
        removed = 0_i64
        if c = cutoff
          while !@samples.empty? && @samples.first.timestamp_ms < c
            sample = @samples.shift
            change.try(&.removed.<<(sample))
            removed += 1
          end
        end

        if cap = max_len
          while @samples.size > cap
            sample = @samples.shift
            change.try(&.removed.<<(sample))
            removed += 1
          end
        end
        removed
      end

      def to_value : Array(Value)
        @samples.map { |s| s.to_value.as(Value) }
      end

      def to_snapshot : Hash(String, Value)
        h = Hash(String, Value).new
        h["max_age_ms"] = @max_age_ms
        h["max_len"] = @max_len
        h["samples"] = to_value
        h
      end

      def self.from_snapshot(data : Hash(String, Value)) : TimeSeriesData
        ts = new(
          max_age_ms: ValueHelpers.as_int64(data["max_age_ms"]?),
          max_len: ValueHelpers.as_int64(data["max_len"]?)
        )
        if raw = data["samples"]?.as?(Array(Value))
          raw.each do |item|
            if pair = item.as?(Array(Value))
              if pair.size >= 2
                t = ValueHelpers.as_int64(pair[0])
                v = ValueHelpers.as_float64(pair[1])
                # Not `add`: loading must not depend on the current time.
                ts.samples << Sample.new(t, v) if t && v
              end
            end
          end
        end
        ts
      end

      private def lower_bound(ts : Int64) : Int32
        lo = 0
        hi = @samples.size
        while lo < hi
          mid = (lo + hi) // 2
          if @samples[mid].timestamp_ms < ts
            lo = mid + 1
          else
            hi = mid
          end
        end
        lo
      end
    end
  end
end
