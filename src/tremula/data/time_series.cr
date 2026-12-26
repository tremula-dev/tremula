require "../types"
require "../errors"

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

      getter samples : Array(Sample)
      property max_age_ms : Int64?
      property max_len : Int64?

      def initialize(@max_age_ms : Int64? = nil, @max_len : Int64? = nil)
        @samples = Array(Sample).new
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
      ) : Sample
        effective_max_age = max_age_ms || @max_age_ms
        effective_max_len = max_len || @max_len
        cutoff = validate_trim!(effective_max_age, effective_max_len, now)

        ts = timestamp_ms || now.to_unix_ms
        sample = Sample.new(ts, value)

        if @samples.empty? || ts > @samples.last.timestamp_ms
          @samples << sample
        elsif ts == @samples.last.timestamp_ms
          @samples[-1] = sample
        else
          # Out-of-order insert: maintain sorted order by timestamp_ms
          idx = lower_bound(ts)
          if idx < @samples.size && @samples[idx].timestamp_ms == ts
            @samples[idx] = sample
          else
            @samples.insert(idx, sample)
          end
        end

        apply_trim!(cutoff, effective_max_len)
        sample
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
      def aggregate(
        agg : String,
        bucket_ms : Int64,
        from_ms : Int64 = Int64::MIN,
        to_ms : Int64 = Int64::MAX,
      ) : Array(Sample)
        raise ClientError.new("ERR", "bucket_ms must be > 0") if bucket_ms <= 0
        slice = range(from_ms, to_ms)
        return Array(Sample).new if slice.empty?

        buckets = Hash(Int64, Array(Float64)).new
        slice.each do |s|
          b = (s.timestamp_ms // bucket_ms) * bucket_ms
          (buckets[b] ||= Array(Float64).new) << s.value
        end

        op = agg.downcase
        result = Array(Sample).new(buckets.size)
        buckets.keys.sort!.each do |b_ts|
          vals = buckets[b_ts]
          agg_val = case op
                    when "avg"   then vals.sum / vals.size.to_f64
                    when "sum"   then vals.sum
                    when "min"   then vals.min
                    when "max"   then vals.max
                    when "count" then vals.size.to_f64
                    when "first" then vals.first
                    when "last"  then vals.last
                    else              raise ClientError.new("ERR", "Unknown aggregation '#{agg}' (expected avg|min|max|sum|count|first|last)")
                    end
          result << Sample.new(b_ts, agg_val)
        end
        result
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

      private def apply_trim!(cutoff : Int64?, max_len : Int64?) : Int64
        removed = 0_i64
        if c = cutoff
          drop = 0
          @samples.each do |s|
            break if s.timestamp_ms >= c
            drop += 1
          end
          if drop > 0
            @samples.shift(drop)
            removed += drop
          end
        end

        if cap = max_len
          if @samples.size > cap
            excess = @samples.size - cap.to_i32
            @samples.shift(excess)
            removed += excess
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
