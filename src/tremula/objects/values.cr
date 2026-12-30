require "awsm-component-runtime"
require "tremula/wire/codec"
require "../node"

# What passing records takes, in addition to what `awsm-component-runtime` offers so far.
class Awsm::Component::DirectCall
  # Passes a list of `count` items. The block gets the address where to write them.
  def push_list(count : Int32, item_size : Int32, align : UInt32, & : UInt64 ->) : Nil
    address = allocate(align, count.to_u64 * item_size)
    yield address
    add(address, &.i32?)
    add(count.to_u64, &.i32?)
  end

  # Copies bytes that something refers to into the memory of the guest. Returns their address.
  def place(bytes : Bytes) : UInt32
    address = allocate(1_u32, bytes.size.to_u64)
    memory.slice(address, bytes.size.to_u64).copy_from(bytes)
    address.to_u32
  end

  # Writes a number at an address that has been allocated.
  def write(address : UInt64, value : T) : Nil forall T
    memory.slice(address, sizeof(T).to_u64).to_unsafe.as(T*).value = value
  end
end

module Tremula
  module Objects
    # Between the values of Tremula and those of the interface `types` in `wit/object.wit`.
    module Values
      extend self
      alias V = Awsm::Component::V
      alias Guest = Awsm::Component::Value

      # The cases of the variant `value`, in their order.
      enum Case : UInt8
        Null
        Boolean
        Integer
        Float
        Text
        Bytes
        Timestamp
        Cbor
      end

      VALUE_SIZE = 16
      # The name and the value.
      FIELD_SIZE = 8 + VALUE_SIZE
      ALIGN      = 8_u32

      def of(node : Node, now : Time) : Guest
        case content = node.value
        when Int64      then V.variant("integer", content)
        when Float64    then V.variant("float", content)
        when Bool       then V.variant("boolean", content)
        when Time       then V.variant("timestamp", content.to_unix_ms)
        when SlabHandle then content.is_string? ? V.variant("text", content.to_value.as(String)) : V.variant("bytes", content.to_value.as(::Bytes))
        else                 V.variant("cbor", Wire::Codec.encode_value(node.to_value(now)))
        end
      end

      def from(guest : Guest) : Value
        variant = guest.as(Awsm::Component::Values::Variant)
        payload = variant.payload
        case variant.name
        when "null"      then nil
        when "timestamp" then time(payload.as(Int64))
        when "cbor"      then decode(payload.as(::Bytes))
        else                  payload.as(Bool | Int64 | Float64 | String | ::Bytes)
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

      # Passes the arguments of a call as `list<field>`.
      def push(call : Awsm::Component::DirectCall, arguments : Hash(String, Value)) : Nil
        call.push_list(arguments.size, FIELD_SIZE, ALIGN) do |address|
          arguments.each do |name, value|
            write_bytes(call, address, name.to_slice)
            write(call, address + 8, value)
            address += FIELD_SIZE
          end
        end
      end

      private def write_bytes(call, address : UInt64, bytes : ::Bytes) : Nil
        # Allocating can move the memory, so it comes first.
        place = call.place(bytes)
        call.write(address, place)
        call.write(address + 4, bytes.size.to_u32)
      end

      private def write(call, address : UInt64, value : Value) : Nil
        kind = case value
               in Nil then Case::Null
               in Bool
                 call.write(address + 8, value ? 1_u8 : 0_u8)
                 Case::Boolean
               in Int64
                 call.write(address + 8, value)
                 Case::Integer
               in Float64
                 call.write(address + 8, value)
                 Case::Float
               in Time
                 call.write(address + 8, value.to_unix_ms)
                 Case::Timestamp
               in String
                 raise ClientError.new("BADREQUEST", "Text must be valid UTF-8") unless value.valid_encoding?
                 write_bytes(call, address + 8, value.to_slice)
                 Case::Text
               in ::Bytes
                 write_bytes(call, address + 8, value)
                 Case::Bytes
               in Array(Value), Hash(String, Value), Set(Value)
                 write_bytes(call, address + 8, Wire::Codec.encode_value(value))
                 Case::Cbor
               end
        call.write(address, kind.value)
      end

      # Reads a `value` out of the memory of the guest.
      def read(call : Awsm::Component::DirectCall, address : UInt64) : Value
        content = address + 8
        case Case.from_value?(call.load(UInt8, address))
        in Case::Null      then nil
        in Case::Boolean   then call.load(UInt8, content) != 0
        in Case::Integer   then call.load(Int64, content)
        in Case::Float     then call.load(Float64, content)
        in Case::Text      then call.load_string(content)
        in Case::Bytes     then call.load_bytes(content).dup
        in Case::Timestamp then time(call.load(Int64, content))
        in Case::Cbor      then decode(call.load_bytes(content))
        in Nil             then raise Awsm::Error::Trap.new("invalid variant discriminant")
        end
      end

      # Reads the variant `answer`.
      def read_answer(call : Awsm::Component::DirectCall, address : UInt64) : Value
        return read(call, address + 8) if call.load(UInt8, address) == 0
        fields = call.load(UInt32, address + 8).to_u64
        result = Hash(String, Value).new
        call.load(UInt32, address + 12).times do |i|
          field = fields + i.to_u64 * FIELD_SIZE
          result[call.load_string(field)] = read(call, field + 8)
        end
        result
      end
    end
  end
end
