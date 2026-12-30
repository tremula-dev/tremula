require "hyperloglog"
require "tremula/types"
require "tremula/wire/codec"

module Tremula
  module Data
    # Probabilistic cardinality estimator backed by `HyperLogLog::Sparse`
    # (`algo-cr/hyperloglog`, precision p=14 -> 16,384 registers, ~0.81% std error,
    # XXH64 hashing, and the Ertl 2017 unbiased estimator).
    # Starts sparse for tiny per-entity sketches and promotes seamlessly to dense.
    class HyperLogLogData
      PRECISION        =   14
      SPARSE_THRESHOLD = 1024

      getter hll : HyperLogLog::Sparse

      def initialize(@hll : HyperLogLog::Sparse = HyperLogLog::Sparse.new(precision: PRECISION, sparse_threshold: SPARSE_THRESHOLD))
      end

      def approx_bytes : Int64
        64_i64 + @hll.byte_size
      end

      # Adds an item. Returns true if the internal register state changed.
      def add(item : Value) : Bool
        case item
        when String then @hll.add(item)
        when Bytes  then @hll.add(item)
        else             @hll.add(Wire::Codec.encode_value(item))
        end
      end

      def merge!(other : HyperLogLogData) : Nil
        @hll.merge(other.hll)
      end

      def count : Int64
        @hll.estimate.round.to_i64
      end

      def to_value : Int64
        count
      end

      def to_snapshot : Hash(String, Value)
        h = Hash(String, Value).new(initial_capacity: 1)
        h["hls"] = @hll.serialize
        h
      end

      def self.from_snapshot(data : Hash(String, Value)) : HyperLogLogData
        if raw = data["hls"]?.as?(Bytes)
          return new(HyperLogLog::Sparse.deserialize(raw))
        end
        new
      end
    end
  end
end
