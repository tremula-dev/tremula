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

      # What an `add` has changed, so that it can be taken back and repeated.
      class Change
        # How many layers there were, and the last of them with the other count.
        getter layers : Int32
        property? done = true
        property other : BloomFilter::Scalable::Layer
        # Bytes of that layer, with what they were at that moment.
        getter bytes = Array({Int32, UInt8}).new
        # Layers that aren't in use.
        property unused = Array(BloomFilter::Scalable::Layer).new

        def initialize(filter : BloomFilter::Scalable)
          @layers = filter.layers.size
          @other = Change.copy(filter.layers.last)
        end

        # With the same bits, but a count of its own.
        def self.copy(layer : BloomFilter::Scalable::Layer) : BloomFilter::Scalable::Layer
          BloomFilter::Scalable::Layer.new(layer.filter, layer.capacity, layer.false_positive_rate, layer.count)
        end

        def size : Int32
          1 + @bytes.size
        end
      end

      # The same as adding each of the items. Returns how many were new.
      def add(items : Array(Value), change : Change) : Int64
        layer = @filter.layers.last
        items.count do |item|
          h1, h2 = BloomFilter::Filter.double_hash(encode_key(item))
          next false if @filter.might_contain_hashes?(h1, h2)
          # What comes then goes into a new layer.
          note(layer.filter, h1, h2, change) unless layer.full?
          @filter.add_hashes(h1, h2)
        end.to_i64
      end

      # The bytes that `Filter#add_hashes?` is going to change.
      private def note(filter : BloomFilter::Filter, h1 : UInt64, h2 : UInt64, change : Change) : Nil
        filter.num_hashes.times do
          index = ((h1.to_u128 &* filter.num_bits.to_u128) >> 67).to_i32!
          change.bytes << {index, filter.bits[index]}
          h1 &+= h2
        end
      end

      def toggle(change : Change) : Nil
        layers, bytes = @filter.layers, change.bytes
        bits = layers[change.layers - 1].filter.bits
        if change.done?
          change.unused = layers.pop(layers.size - change.layers)
          (bytes.size - 1).downto(0) { |i| exchange(bits, bytes, i) }
        else
          bytes.each_index { |i| exchange(bits, bytes, i) }
          layers.concat(change.unused)
          change.unused = Array(BloomFilter::Scalable::Layer).new
        end
        layers[change.layers - 1], change.other = change.other, layers[change.layers - 1]
        change.done = !change.done?
      end

      private def exchange(bits : Bytes, bytes : Array({Int32, UInt8}), i : Int32) : Nil
        index, other = bytes[i]
        bytes[i] = {index, bits[index]}
        bits[index] = other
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
