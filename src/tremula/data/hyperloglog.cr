require "hyperloglog"
require "xxhash"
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

      # What an `add` has changed: registers with their other values.
      class Change
        getter registers = Array({UInt16, UInt8}).new
        property? done = true

        def size : Int32
          @registers.size
        end
      end

      # Whether adding so many may change how all of it is stored.
      def may_convert?(count : Int32) : Bool
        @hll.sparse_registers.try { |registers| registers.size + count >= @hll.sparse_threshold } || false
      end

      # The same as adding each of the items, if `may_convert?` is false. Returns whether anything has changed.
      def add(items : Array(Value), change : Change) : Bool
        items.each do |item|
          hash = case item
                 when String then XXHash.hash64(item)
                 when Bytes  then XXHash.hash64(item)
                 else             XXHash.hash64(Wire::Codec.encode_value(item))
                 end
          index = (hash >> (64 - @hll.precision)).to_u16!
          before = register(index)
          change.registers << {index, before} if @hll.add_hash(hash)
        end
        !change.registers.empty?
      end

      private def register(index : UInt16) : UInt8
        if registers = @hll.dense_registers
          registers[index]
        else
          @hll.sparse_registers.not_nil![index]? || 0_u8
        end
      end

      def toggle(change : Change) : Nil
        list = change.registers
        size = list.size
        size.times do |n|
          i = change.done? ? size - 1 - n : n
          index, other = list[i]
          list[i] = {index, register(index)}
          if registers = @hll.dense_registers
            registers[index] = other
          elsif registers = @hll.sparse_registers
            other == 0_u8 ? registers.delete(index) : (registers[index] = other)
          end
        end
        change.done = !change.done?
      end

      def dup : HyperLogLogData
        HyperLogLogData.new(@hll.dup)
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
