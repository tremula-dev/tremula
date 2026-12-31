require "awsm-component-runtime"
require "tremula/wire/codec"
require "../node"
require "../storage/node_codec"
require "./work"

module Tremula
  module Objects
    # Between the values of Tremula and those of the interface `types` in `wit/object.wit`.
    module Values
      extend self
      alias Place = Awsm::Component::DirectValue

      # The cases of the variant `value`, in their order.
      enum Case
        Null
        Boolean
        Integer
        Float
        Text
        Bytes
        Timestamp
        Cbor
      end

      # Writes the content of a node as a `value`. The buffer is for what takes more than a number or text.
      def write(place : Place, node : Node, now : Time, buffer : IO::Memory, work : Work) : Nil
        case content = node.value
        when Int64, Float64, Bool, Time then write(place, content)
        when SlabHandle
          bytes = content.to_bytes_view
          work.pay(bytes.size // Work::BYTES)
          text = content.is_string?
          raise ClientError.new("BADREQUEST", "Text must be valid UTF-8") if text && !Unicode.valid?(bytes)
          place.write_case((text ? Case::Text : Case::Bytes).value, bytes)
        when MapData, ListData
          buffer.clear
          Storage::NodeCodec.encode_value_of(node, now, buffer, work)
          place.write_case(Case::Cbor.value, buffer.to_slice)
        else
          work.pay_for(node)
          write(place, node.to_value(now))
        end
      end

      private def decode(bytes : ::Bytes) : Value
        Wire::Codec.decode_value(bytes, Wire::Codec::MAX_REQUEST_DEPTH)
      end

      private def time(ms : Int64) : Time
        Time.unix_ms(ms)
      rescue ArgumentError | OverflowError
        raise ClientError.new("BADREQUEST", "The timestamp is out of range")
      end

      # Writes the arguments of a call as `list<field>`.
      def write_fields(place : Place, arguments : Hash(String, Value)) : Nil
        place.allocate(arguments.size)
        arguments.each_with_index do |(name, value), i|
          field = place[i]
          field[0].write(name)
          write(field[1], value)
        end
      end

      # Writes a `value`.
      def write(place : Place, value : Value) : Nil
        case value
        in Nil     then place.write_case(Case::Null.value)
        in Bool    then place.write_case(Case::Boolean.value, value)
        in Int64   then place.write_case(Case::Integer.value, value)
        in Float64 then place.write_case(Case::Float.value, value)
        in Time    then place.write_case(Case::Timestamp.value, value.to_unix_ms)
        in String
          raise ClientError.new("BADREQUEST", "Text must be valid UTF-8") unless value.valid_encoding?
          place.write_case(Case::Text.value, value)
        in ::Bytes                                       then place.write_case(Case::Bytes.value, value)
        in Array(Value), Hash(String, Value), Set(Value) then place.write_case(Case::Cbor.value, Wire::Codec.encode_value(value))
        end
      end

      # Reads a `value`.
      def read(place : Place, work : Work) : Value
        case Case.new(place.case_index)
        in Case::Null    then nil
        in Case::Boolean then place.payload.read(Bool)
        in Case::Integer then place.payload.read(Int64)
        in Case::Float   then place.payload.read(Float64)
        in Case::Text
          place.payload.read_text do |text|
            work.pay(text.size)
            String.new(text)
          end
        in Case::Bytes
          bytes = place.payload.bytes
          work.pay(bytes.size // Work::BYTES)
          bytes.dup
        in Case::Timestamp then time(place.payload.read(Int64))
        in Case::Cbor
          bytes = place.payload.bytes
          work.pay(Work.of_cbor(bytes))
          decode(bytes)
        end
      end

      # For text in a `value` that nobody wants to have.
      def pay_for_text(place : Place, work : Work) : Nil
        place.payload.read_text { |text| work.pay(text.size) } if Case.new(place.case_index).text?
      end

      # Reads an `answer`.
      def read_answer(place : Place, work : Work) : Value
        return read(place.payload, work) if place.case_index == 0
        result = Hash(String, Value).new
        place.payload.each do |field|
          name = field[0].read_text do |text|
            work.pay(Work::NODE + text.size)
            String.new(text)
          end
          result[name] = read(field[1], work)
        end
        result
      end
    end
  end
end
