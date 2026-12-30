require "bloom-filter"
require "tremula/types"
require "tremula/wire/codec"

module Tremula
  module Data
    # Scalable probabilistic membership filter backed by `BloomFilter::Scalable`
    # (`algo-cr/bloom-filter`). Materializes automatically on first `bloom.add`
    # and transparently chains larger, tighter layers when capacity is exceeded.
    class BloomFilterData
      DEFAULT_CAPACITY   = BloomFilter::Scalable::DEFAULT_INITIAL_CAPACITY
      DEFAULT_ERROR_RATE = BloomFilter::Scalable::DEFAULT_FALSE_POSITIVE_RATE

      getter filter : BloomFilter::Scalable

      def self.create(capacity : Int64 = DEFAULT_CAPACITY, error_rate : Float64 = DEFAULT_ERROR_RATE) : BloomFilterData
        cap = Math.max(16_i64, capacity)
        err = error_rate.clamp(1e-7, 0.5)
        new(BloomFilter::Scalable.new(initial_capacity: cap, false_positive_rate: err))
      end

      def initialize(@filter : BloomFilter::Scalable = BloomFilter::Scalable.new)
      end

      def count : Int64
        @filter.count
      end

      def approx_bytes : Int64
        64_i64 + @filter.layer_count.to_i64 * 64_i64 + @filter.byte_size
      end

      # Returns true if the item was likely not already present.
      def add(item : Value) : Bool
        @filter.add(encode_key(item))
      end

      def exists?(item : Value) : Bool
        @filter.might_contain?(encode_key(item))
      end

      def to_value : Hash(String, Value)
        h = Hash(String, Value).new(initial_capacity: 4)
        h["layers"] = @filter.layer_count.to_i64
        h["count"] = @filter.count
        h["capacity"] = @filter.layers.sum(&.capacity)
        h["bytes"] = @filter.byte_size
        h
      end

      def to_snapshot : Hash(String, Value)
        h = Hash(String, Value).new(initial_capacity: 1)
        h["sbf"] = @filter.to_bytes
        h
      end

      def self.from_snapshot(data : Hash(String, Value)) : BloomFilterData
        if raw = data["sbf"]?.as?(Bytes)
          return new(BloomFilter::Scalable.from_bytes(raw))
        end
        create
      end

      @[AlwaysInline]
      private def encode_key(item : Value) : Bytes
        case item
        when String then item.to_slice
        when Bytes  then item
        else             Wire::Codec.encode_value(item)
        end
      end
    end
  end
end
