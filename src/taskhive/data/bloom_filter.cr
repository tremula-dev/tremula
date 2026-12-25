require "../types"
require "../wire/codec"

module TaskHive
  module Data
    # Scalable probabilistic membership filter using double hashing
    # (FNV-1a + SplitMix64). Materializes automatically on first `bloom.add`
    # and transparently appends a doubled, tighter layer if it exceeds capacity,
    # keeping false-positive rates bounded without requiring pre-creation.
    class BloomFilterData
      DEFAULT_CAPACITY   = 1024_i64
      DEFAULT_ERROR_RATE =     0.01
      TIGHTENING_RATIO   =      0.5
      GROWTH_FACTOR      =    2_i64

      class Layer
        getter bits : Bytes
        getter num_bits : UInt64
        getter num_hashes : UInt8
        getter capacity : Int64
        getter error_rate : Float64
        getter count : Int64

        def self.create(capacity : Int64, error_rate : Float64) : Layer
          cap = Math.max(16_i64, capacity)
          err = error_rate.clamp(1e-7, 0.5)
          m = (-cap.to_f64 * Math.log(err) / (Math.log(2.0) ** 2)).ceil.to_u64
          m = Math.max(64_u64, m)
          k = ((m.to_f64 / cap.to_f64) * Math.log(2.0)).round.to_i32.clamp(1, 30).to_u8
          byte_len = ((m + 7_u64) // 8_u64).to_i32
          new(Bytes.new(byte_len, 0_u8), m, k, cap, err, 0_i64)
        end

        def initialize(@bits, @num_bits, @num_hashes, @capacity, @error_rate, @count = 0_i64)
        end

        def full? : Bool
          @count >= @capacity
        end

        def add_hashed(h1 : UInt64, h2 : UInt64) : Bool
          newly_set = false
          @num_hashes.times do |i|
            pos = (h1 &+ (i.to_u64 &* h2)) % @num_bits
            byte_idx = (pos >> 3).to_i32
            bit_mask = 1_u8 << (pos & 7_u64)
            if (@bits[byte_idx] & bit_mask) == 0_u8
              @bits[byte_idx] |= bit_mask
              newly_set = true
            end
          end
          @count += 1 if newly_set
          newly_set
        end

        def exists_hashed?(h1 : UInt64, h2 : UInt64) : Bool
          @num_hashes.times do |i|
            pos = (h1 &+ (i.to_u64 &* h2)) % @num_bits
            byte_idx = (pos >> 3).to_i32
            bit_mask = 1_u8 << (pos & 7_u64)
            return false if (@bits[byte_idx] & bit_mask) == 0_u8
          end
          true
        end

        def to_snapshot : Hash(String, Value)
          h = Hash(String, Value).new(initial_capacity: 6)
          h["bits"] = @bits.dup
          h["num_bits"] = @num_bits.to_i64
          h["num_hashes"] = @num_hashes.to_i64
          h["capacity"] = @capacity
          h["error_rate"] = @error_rate
          h["count"] = @count
          h
        end

        def self.from_snapshot(data : Hash(String, Value)) : Layer
          bits = data["bits"]?.as?(Bytes) || Bytes.new(8, 0_u8)
          num_bits = (ValueHelpers.as_int64(data["num_bits"]?) || (bits.bytesize * 8).to_i64).to_u64
          num_hashes = (ValueHelpers.as_int64(data["num_hashes"]?) || 7_i64).to_u8
          capacity = ValueHelpers.as_int64(data["capacity"]?) || DEFAULT_CAPACITY
          error_rate = ValueHelpers.as_float64(data["error_rate"]?) || DEFAULT_ERROR_RATE
          count = ValueHelpers.as_int64(data["count"]?) || 0_i64
          new(bits.dup, num_bits, num_hashes, capacity, error_rate, count)
        end
      end

      getter layers : Array(Layer)

      def self.create(capacity : Int64 = DEFAULT_CAPACITY, error_rate : Float64 = DEFAULT_ERROR_RATE) : BloomFilterData
        new([Layer.create(capacity, error_rate)])
      end

      def initialize(@layers : Array(Layer))
      end

      def count : Int64
        @layers.sum(&.count)
      end

      def approx_bytes : Int64
        64_i64 + @layers.sum { |l| 48_i64 + l.bits.bytesize.to_i64 }
      end

      # Returns true if the item was likely not already present.
      def add(item : Value) : Bool
        h1, h2 = hash_pair(item)
        return false if @layers.any?(&.exists_hashed?(h1, h2))

        active = @layers.last
        if active.full?
          active = Layer.create(active.capacity * GROWTH_FACTOR, active.error_rate * TIGHTENING_RATIO)
          @layers << active
        end

        active.add_hashed(h1, h2)
      end

      def exists?(item : Value) : Bool
        h1, h2 = hash_pair(item)
        @layers.any?(&.exists_hashed?(h1, h2))
      end

      def to_value : Hash(String, Value)
        h = Hash(String, Value).new(initial_capacity: 4)
        h["layers"] = @layers.size.to_i64
        h["count"] = count
        h["capacity"] = @layers.sum(&.capacity)
        h["bytes"] = @layers.sum(&.bits.bytesize.to_i64)
        h
      end

      def to_snapshot : Hash(String, Value)
        h = Hash(String, Value).new(initial_capacity: 1)
        h["layers"] = @layers.map { |l| l.to_snapshot.as(Value) }
        h
      end

      def self.from_snapshot(data : Hash(String, Value)) : BloomFilterData
        if raw_layers = data["layers"]?.as?(Array(Value))
          layers = Array(Layer).new(raw_layers.size)
          raw_layers.each do |entry|
            if lm = entry.as?(Hash(String, Value))
              layers << Layer.from_snapshot(lm)
            end
          end
          return new(layers) unless layers.empty?
        end
        create
      end

      private def hash_pair(item : Value) : {UInt64, UInt64}
        raw = case item
              when String then item.to_slice
              when Bytes  then item
              else             Wire::Codec.encode_value(item)
              end

        h1 = 14695981039346656037_u64
        raw.each do |b|
          h1 ^= b.to_u64
          h1 &*= 1099511628211_u64
        end

        z = h1 &+ 0x9e3779b97f4a7c15_u64
        z = (z ^ (z >> 30)) &* 0xbf58476d1ce4e5b9_u64
        z = (z ^ (z >> 27)) &* 0x94d049bb133111eb_u64
        h2 = (z ^ (z >> 31)) | 1_u64

        {h1, h2}
      end
    end
  end
end
