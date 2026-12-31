require "awsm-component-runtime"
require "../node"

module Tremula
  module Objects
    # What a call costs that classes and gates can do, in units of awsm: about one for each instruction.
    #
    # There is no limit on time, because then the same call would be refused on a machine that is busy. So
    # host functions have to pay for what they do. On an Apple M5 Max, a unit takes at most 2 ns,
    # whatever a component does (see `benchmarks/work.cr`).
    module Work
      # Any call of a function of the interfaces `tree` and `before`.
      CALL = 50
      # Something in a map or list that has to be converted, or whose name has.
      NODE = 25
      # Something that is only counted.
      LOOK = 2
      # A time, whose text has to be made.
      TIME = 150
      # As many bytes are checked and copied for a unit.
      BYTES = 2
      # Telling a guest what it did wrong, besides the text.
      ERROR = 5_000
      # Each byte of a path.
      PATH = 2
      # An entry of the result of `details`.
      DETAIL = 400
      # A change of the tree.
      CHANGE = 600
      # A step back to what was before a change, or forward again.
      UNDO   =  10
      RANDOM = 500
      # Any function of WASI.
      WASI = 500

      @meter : Awsm::Runtime::Meter?
      # What it had at the beginning.
      @granted = 0_i64
      # How much the call has done.
      getter work = 0_i64

      # Runs the block, in which this pays from `meter`.
      def working(meter : Awsm::Runtime::Meter, & : -> T) : T forall T
        excess = meter.remaining - @allowance
        meter.consume(excess) if excess > 0
        @granted = meter.remaining
        @meter = meter
        yield
      ensure
        @meter = nil
        @work = Math.min(@granted, @granted - meter.remaining)
      end

      # Raises if that is more than what is left, which ends the call.
      def pay(units : Int) : Nil
        @meter.try(&.pay(units.to_u64)) if units > 0
      end

      # For converting a collection, without what is in the nodes below it.
      def pay_for(node : Node) : Nil
        content = node.value
        pay(case content
        when MapData, ListData                            then NODE * content.size
        when Data::BloomFilterData, Data::HyperLogLogData then content.approx_bytes // BYTES
        when Data::StreamData, Data::TimeSeriesData       then NODE * 4 * content.size + content.approx_bytes // BYTES
        when Data::SortedSetData                          then NODE * 4 * content.size + content.approx_bytes // BYTES
        when SetData                                      then NODE * content.size + node.own_bytes // BYTES
        when Time                                         then TIME
        when String, Bytes                                then content.bytesize // BYTES
        else                                                   0
        end)
      end

      # For converting and storing a value.
      def self.of(value : Value) : Int64
        case value
        when Hash(String, Value) then value.sum(0_i64) { |key, item| NODE * 4 + key.bytesize // BYTES + of(item) }
        when Array(Value)        then value.sum(0_i64) { |item| NODE * 4 + of(item) }
        when Set(Value)          then (NODE * 4 * value.size).to_i64
        when Time                then TIME.to_i64
        when String, Bytes       then (value.bytesize // BYTES).to_i64
        else                          0_i64
        end
      end

      # For reading CBOR, without doing it yet.
      def self.of_cbor(bytes : Bytes) : Int64
        items = 0_i64
        i = 0_u64
        while i < bytes.size
          items += 1
          head = bytes.unsafe_fetch(i)
          i += 1
          argument = (head & 0x1f).to_u64
          if 24 <= argument <= 27
            size = 1 << (argument - 24)
            break if i + size > bytes.size
            argument = bytes[i, size].reduce(0_u64) { |sum, byte| sum << 8 | byte }
            i += size
          end
          # What is wrong with it, that will show when it is read.
          i += Math.min(argument, bytes.size.to_u64) if (head >> 5).in?(2, 3)
        end
        items * NODE * 2 + bytes.size // BYTES
      end

      # Random bytes cost more than others.
      def self.of_random(name : String, arguments : Array(Awsm::Component::Value)) : Int64
        name.ends_with?("-bytes") ? Math.min(arguments.first?.as?(UInt64) || 0_u64, 1_u64 << 20).to_i64 * 4 : 0_i64
      end
    end
  end
end
