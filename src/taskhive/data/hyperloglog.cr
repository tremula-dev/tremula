require "../types"
require "../wire/codec"

module TaskHive
  module Data
    # Probabilistic cardinality estimator (HyperLogLog, precision p=14 -> 16384 registers, ~0.81% std error).
    # Uses a sparse representation for small cardinalities and promotes to a
    # 16 KB dense register array only when needed, keeping nested per-entity HLLs tiny.
    class HyperLogLogData
      PRECISION        = 14
      NUM_REGISTERS    = 1 << PRECISION # 16384
      SPARSE_THRESHOLD = 1024
      ALPHA_M          = 0.7213 / (1.0 + 1.079 / NUM_REGISTERS.to_f64)

      @sparse : Hash(UInt16, UInt8)?
      @dense : Bytes?

      def initialize
        @sparse = Hash(UInt16, UInt8).new
        @dense = nil
      end

      def initialize(dense : Bytes)
        @sparse = nil
        @dense = dense
      end

      def approx_bytes : Int64
        if d = @dense
          64_i64 + d.bytesize.to_i64
        elsif s = @sparse
          64_i64 + s.size.to_i64 * 12_i64
        else
          64_i64
        end
      end

      # Adds an item. Returns true if the internal register state changed.
      def add(item : Value) : Bool
        h = hash64(item)
        idx = (h >> (64 - PRECISION)).to_u16
        remaining = h << PRECISION
        rho = leading_zeros(remaining, 64 - PRECISION) + 1_u8
        set_register(idx, rho)
      end

      def merge!(other : HyperLogLogData) : Nil
        if other_dense = other.dense_registers
          promote_to_dense!
          my_dense = @dense.not_nil!
          NUM_REGISTERS.times do |i|
            my_dense[i] = other_dense[i] if other_dense[i] > my_dense[i]
          end
        elsif other_sparse = other.sparse_registers
          other_sparse.each do |idx, val|
            set_register(idx, val)
          end
        end
      end

      def count : Int64
        if s = @sparse
          zero_regs = NUM_REGISTERS - s.size
          # Linear counting for small cardinalities
          if zero_regs > 0
            return (NUM_REGISTERS.to_f64 * Math.log(NUM_REGISTERS.to_f64 / zero_regs.to_f64)).round.to_i64
          end
        end

        regs = @dense
        return 0_i64 unless regs

        sum = 0.0
        zeros = 0
        NUM_REGISTERS.times do |i|
          v = regs[i]
          zeros += 1 if v == 0
          sum += 2.0 ** (-v.to_i32)
        end

        estimate = ALPHA_M * (NUM_REGISTERS.to_f64 ** 2) / sum

        if estimate <= 2.5 * NUM_REGISTERS && zeros > 0
          estimate = NUM_REGISTERS.to_f64 * Math.log(NUM_REGISTERS.to_f64 / zeros.to_f64)
        end

        estimate.round.to_i64
      end

      def dense_registers : Bytes?
        @dense
      end

      def sparse_registers : Hash(UInt16, UInt8)?
        @sparse
      end

      def to_value : Int64
        count
      end

      def to_snapshot : Hash(String, Value)
        h = Hash(String, Value).new(initial_capacity: 2)
        if d = @dense
          h["mode"] = "dense"
          h["registers"] = d.dup
        elsif s = @sparse
          h["mode"] = "sparse"
          pairs = Array(Value).new(s.size * 2)
          s.each do |k, v|
            pairs << k.to_i64
            pairs << v.to_i64
          end
          h["pairs"] = pairs
        end
        h
      end

      def self.from_snapshot(data : Hash(String, Value)) : HyperLogLogData
        if data["mode"]? == "dense"
          if regs = data["registers"]?.as?(Bytes)
            return new(regs.dup)
          end
        end
        hll = new
        if pairs = data["pairs"]?.as?(Array(Value))
          i = 0
          while i + 1 < pairs.size
            idx = (ValueHelpers.as_int64(pairs[i]) || 0_i64).to_u16
            val = (ValueHelpers.as_int64(pairs[i + 1]) || 0_i64).to_u8
            hll.set_register(idx, val)
            i += 2
          end
        end
        hll
      end

      protected def set_register(idx : UInt16, rho : UInt8) : Bool
        if d = @dense
          if rho > d[idx]
            d[idx] = rho
            return true
          end
          return false
        end

        s = @sparse.not_nil!
        existing = s[idx]? || 0_u8
        if rho > existing
          s[idx] = rho
          promote_to_dense! if s.size >= SPARSE_THRESHOLD
          true
        else
          false
        end
      end

      private def promote_to_dense! : Nil
        return if @dense
        dense = Bytes.new(NUM_REGISTERS, 0_u8)
        @sparse.try &.each do |idx, val|
          dense[idx] = val
        end
        @dense = dense
        @sparse = nil
      end

      private def hash64(item : Value) : UInt64
        raw = case item
              when String then item.to_slice
              when Bytes  then item
              else             Wire::Codec.encode_value(item)
              end
        # FNV-1a + SplitMix64 finalizer for strong bit distribution
        h = 14695981039346656037_u64
        raw.each do |b|
          h ^= b.to_u64
          h &*= 1099511628211_u64
        end
        h ^= h >> 30
        h &*= 0xbf58476d1ce4e5b9_u64
        h ^= h >> 27
        h &*= 0x94d049bb133111eb_u64
        h ^ (h >> 31)
      end

      private def leading_zeros(val : UInt64, max_bits : Int32) : UInt8
        return max_bits.to_u8 if val == 0_u64
        val.leading_zeros_count.to_u8
      end
    end
  end
end
