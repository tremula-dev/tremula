require "../types"
require "../errors"
require "../slab_allocator"

module Tremula
  module Wire
    # Raised when a payload is not valid under the CBOR profile, or is not a valid
    # request envelope. Framing is intact, so the connection stays usable.
    class DecodeError < ClientError
      def initialize(detail : String)
        super("BADREQUEST", detail)
      end
    end

    # A command request. On the wire it is the positional CBOR array
    # `[op, path?, value?, opts?]` with trailing nulls omitted.
    struct Request
      getter op : String
      getter path : String?
      getter value : Value
      getter opts : Hash(String, Value)?

      def initialize(
        @op : String,
        @path : String? = nil,
        @value : Value = nil,
        @opts : Hash(String, Value)? = nil,
      )
      end

      # Number of array elements left once trailing nulls are dropped.
      def arity : Int32
        return 4 if @opts
        return 3 unless @value.nil?
        @path ? 2 : 1
      end

      # The envelope as a plain value, for nesting inside another request.
      def to_value : Array(Value)
        elements = [@op, @path, @value, @opts] of Value
        elements.truncate(0, arity)
      end

      def self.from_value(val : Value) : Request
        elements = val.as?(Array(Value)) || raise DecodeError.new("Request must be an array [op, path?, value?, opts?]")
        raise DecodeError.new("Request must have 1 to 4 elements, got #{elements.size}") unless 1 <= elements.size <= 4
        op = elements[0].as?(String) || raise DecodeError.new("Request op must be text")
        path = elements[1]?
        raise DecodeError.new("Request path must be text or null") unless path.is_a?(String?)
        opts = elements[3]?
        raise DecodeError.new("Request opts must be a map or null") unless opts.is_a?(Hash(String, Value)?)
        new(op: op, path: path, value: elements[2]?, opts: opts)
      end
    end

    # Zero-allocation decoded request view holding a raw Bytes slice for `path`
    # directly into the frame buffer. Avoids `String.new(path)` on fast-path GET/INCR.
    struct RawRequest
      getter op : String
      getter path_bytes : Bytes?
      getter value : Value
      getter opts : Hash(String, Value)?

      def initialize(@op, @path_bytes = nil, @value = nil, @opts = nil)
      end

      def to_request : Request
        p_str = @path_bytes.try { |b| String.new(b) }
        Request.new(op: @op, path: p_str, value: @value, opts: @opts)
      end
    end

    # Stack-allocated, zero-heap-allocation binary reader over a Bytes slice.
    # Eliminates `IO::Memory.new(bytes)` heap allocation on every incoming frame.
    struct SliceReader
      def initialize(@bytes : Bytes, @pos : Int32 = 0, @reserved : Int32 = 0)
      end

      def remaining : Int32
        @bytes.bytesize - @pos
      end

      def available : Int32
        Math.max(remaining - @reserved, 0)
      end

      @[AlwaysInline]
      def reserve(bytes : Int32) : Nil
        @reserved += bytes
      end

      @[AlwaysInline]
      def unreserve(bytes : Int32) : Nil
        @reserved -= bytes
      end

      @[AlwaysInline]
      def read_byte : UInt8
        raise DecodeError.new("Truncated CBOR payload") if @pos >= @bytes.bytesize
        b = @bytes.to_unsafe[@pos]
        @pos += 1
        b
      end

      @[AlwaysInline]
      def read_slice(len : Int32) : Bytes
        raise DecodeError.new("Truncated CBOR payload") if len > remaining
        slice = @bytes[@pos, len]
        @pos += len
        slice
      end

      @[AlwaysInline]
      def read_u16_be : UInt16
        s = read_slice(2)
        IO::ByteFormat::BigEndian.decode(UInt16, s)
      end

      @[AlwaysInline]
      def read_u32_be : UInt32
        s = read_slice(4)
        IO::ByteFormat::BigEndian.decode(UInt32, s)
      end

      @[AlwaysInline]
      def read_u64_be : UInt64
        s = read_slice(8)
        IO::ByteFormat::BigEndian.decode(UInt64, s)
      end

      @[AlwaysInline]
      def read_f32_be : Float32
        s = read_slice(4)
        IO::ByteFormat::BigEndian.decode(Float32, s)
      end

      @[AlwaysInline]
      def read_f64_be : Float64
        s = read_slice(8)
        IO::ByteFormat::BigEndian.decode(Float64, s)
      end
    end

    # Self-contained codec for the RFC 8949 subset defined in docs/PROTOCOL.md.
    # Uses stack-allocated SliceReader for zero-alloc envelope/key decoding.
    module Codec
      # Nesting allowed in the payload of an ordinary request. Together with
      # `Paths::MAX_SEGMENTS` this bounds how deep a stored tree can get.
      MAX_REQUEST_DEPTH = 128

      # Nesting allowed everywhere else: responses, which can be as deep as a stored
      # tree, and snapshots and slot transfers, which use two levels per tree level.
      MAX_DEPTH = 1024

      # Initial capacity cap for decoded collections so a forged length cannot trigger
      # a large allocation before elements are actually read.
      MAX_INITIAL_CAPACITY = 1024

      TAG_DATETIME =   0_u64
      TAG_EPOCH    =   1_u64
      TAG_SET      = 258_u64

      MAJOR_UINT   = 0_u8
      MAJOR_NEGINT = 1_u8
      MAJOR_BYTES  = 2_u8
      MAJOR_TEXT   = 3_u8
      MAJOR_ARRAY  = 4_u8
      MAJOR_MAP    = 5_u8
      MAJOR_TAG    = 6_u8
      MAJOR_SIMPLE = 7_u8

      SIMPLE_FALSE     = 0xf4_u8
      SIMPLE_TRUE      = 0xf5_u8
      SIMPLE_NULL      = 0xf6_u8
      SIMPLE_UNDEFINED = 0xf7_u8
      SIMPLE_F16       = 0xf9_u8
      SIMPLE_F32       = 0xfa_u8
      SIMPLE_F64       = 0xfb_u8

      def self.encode_value(value : Value) : Bytes
        io = IO::Memory.new
        encode_value(value, io)
        io.to_slice
      end

      def self.encode_value(value : Value, io : IO) : Nil
        write_value(io, value)
      end

      # Encodes an off-heap SlabHandle directly to CBOR text or bytes without
      # allocating an intermediate heap String or Bytes copy.
      def self.encode_slab_handle(handle : SlabHandle, io : IO) : Nil
        major = handle.is_string? ? MAJOR_TEXT : MAJOR_BYTES
        write_head(io, major, handle.len.to_u64)
        io.write(handle.to_bytes_view) if handle.len > 0
      end

      def self.decode_value(bytes : Bytes, max_depth : Int32 = MAX_DEPTH) : Value
        reader = SliceReader.new(bytes)
        value = read_value(pointerof(reader), max_depth)
        reject_trailing!(reader)
        value
      end

      def self.encode_request(request : Request) : Bytes
        io = IO::Memory.new(64)
        encode_request(request, io)
        io.to_slice
      end

      # Encodes a Request without allocating an intermediate Array.
      def self.encode_request(request : Request, io : IO) : Nil
        arity = request.arity
        write_head(io, MAJOR_ARRAY, arity.to_u64)
        write_text(io, request.op)
        write_value(io, request.path) if arity > 1
        write_value(io, request.value) if arity > 2
        write_value(io, request.opts) if arity > 3
      end

      # Decodes a Request with zero heap String allocations for a known `op` or `path`.
      def self.decode_raw_request(bytes : Bytes) : RawRequest
        reader = SliceReader.new(bytes)
        r = pointerof(reader)

        initial = r.value.read_byte
        unless (initial >> 5) == MAJOR_ARRAY
          raise DecodeError.new("Request must be an array [op, path?, value?, opts?]")
        end
        arity = read_arg(r, initial & 0x1f_u8)
        raise DecodeError.new("Request must have 1 to 4 elements, got #{arity}") unless 1 <= arity <= 4
        raise DecodeError.new("Truncated CBOR payload") if arity > r.value.remaining
        r.value.reserve(arity.to_i32)

        r.value.unreserve(1)
        op = intern_op(read_text(r))
        max_depth = op.starts_with?("cluster.") ? MAX_DEPTH : MAX_REQUEST_DEPTH
        path_bytes = if arity > 1
                       r.value.unreserve(1)
                       read_optional_text(r)
                     end
        value = if arity > 2
                  r.value.unreserve(1)
                  read_value(r, max_depth)
                end
        opts = if arity > 3
                 r.value.unreserve(1)
                 read_value(r, max_depth)
               end
        raise DecodeError.new("Request opts must be a map or null") unless opts.is_a?(Hash(String, Value)?)
        reject_trailing!(reader)

        RawRequest.new(op: op, path_bytes: path_bytes, value: value, opts: opts)
      end

      def self.decode_request(bytes : Bytes) : Request
        decode_raw_request(bytes).to_request
      end

      def self.encode_error(error : ClientError) : Bytes
        io = IO::Memory.new(64)
        encode_error(error, io)
        io.to_slice
      end

      def self.encode_error(error : ClientError, io : IO) : Nil
        write_head(io, MAJOR_MAP, 2_u64)
        write_text(io, "code")
        write_text(io, error.code)
        write_text(io, "message")
        write_text(io, error.detail)
      end

      def self.decode_error(bytes : Bytes) : ClientError
        val = decode_value(bytes)
        if map = val.as?(Hash(String, Value))
          code = map["code"]?.as?(String) || "ERR"
          msg = map["message"]?.as?(String) || "Unknown error"
          ClientError.new(code, msg)
        else
          ClientError.new("ERR", val.to_s)
        end
      end

      # Returns a static compile-time String literal for hot op names (zero heap alloc).
      private def self.intern_op(slice : Bytes) : String
        case slice.bytesize
        when 3
          return "get" if slice == "get".to_slice
          return "set" if slice == "set".to_slice
          return "del" if slice == "del".to_slice
        when 4
          return "incr" if slice == "incr".to_slice
          return "decr" if slice == "decr".to_slice
          return "ping" if slice == "ping".to_slice
          return "pttl" if slice == "pttl".to_slice
          return "type" if slice == "type".to_slice
        when 5
          return "merge" if slice == "merge".to_slice
          return "batch" if slice == "batch".to_slice
          return "watch" if slice == "watch".to_slice
          return "hello" if slice == "hello".to_slice
        when 6
          return "exists" if slice == "exists".to_slice
          return "expire" if slice == "expire".to_slice
          return "toggle" if slice == "toggle".to_slice
        when 8
          return "get_meta" if slice == "get_meta".to_slice
          return "zset.add" if slice == "zset.add".to_slice
          return "children" if slice == "children".to_slice
        when 10
          return "stream.add" if slice == "stream.add".to_slice
        end
        String.new(slice)
      end

      # --- Encoder ---

      private def self.write_value(io : IO, value : Value) : Nil
        case value
        when Nil
          io.write_byte(SIMPLE_NULL)
        when Bool
          io.write_byte(value ? SIMPLE_TRUE : SIMPLE_FALSE)
        when Int64
          if value >= 0
            write_head(io, MAJOR_UINT, value.to_u64)
          else
            n = (-(value + 1)).to_u64
            write_head(io, MAJOR_NEGINT, n)
          end
        when Float64
          io.write_byte(SIMPLE_F64)
          io.write_bytes(value, IO::ByteFormat::BigEndian)
        when String
          write_head(io, MAJOR_TEXT, value.bytesize.to_u64)
          io.write(value.to_slice)
        when Bytes
          write_head(io, MAJOR_BYTES, value.bytesize.to_u64)
          io.write(value)
        when Time
          write_head(io, MAJOR_TAG, TAG_DATETIME)
          str = value.to_utc.to_rfc3339(fraction_digits: 9)
          write_head(io, MAJOR_TEXT, str.bytesize.to_u64)
          io.write(str.to_slice)
        when Array(Value)
          write_head(io, MAJOR_ARRAY, value.size.to_u64)
          value.each { |item| write_value(io, item) }
        when Hash(String, Value)
          write_head(io, MAJOR_MAP, value.size.to_u64)
          value.each do |k, v|
            write_head(io, MAJOR_TEXT, k.bytesize.to_u64)
            io.write(k.to_slice)
            write_value(io, v)
          end
        when Set(Value)
          write_head(io, MAJOR_TAG, TAG_SET)
          write_head(io, MAJOR_ARRAY, value.size.to_u64)
          value.each { |item| write_value(io, item) }
        end
      end

      private def self.write_text(io : IO, str : String) : Nil
        write_head(io, MAJOR_TEXT, str.bytesize.to_u64)
        io.write(str.to_slice)
      end

      private def self.write_head(io : IO, major : UInt8, value : UInt64) : Nil
        prefix = major << 5
        if value < 24_u64
          io.write_byte(prefix | value.to_u8)
        elsif value <= UInt8::MAX
          io.write_byte(prefix | 24_u8)
          io.write_byte(value.to_u8)
        elsif value <= UInt16::MAX
          io.write_byte(prefix | 25_u8)
          io.write_bytes(value.to_u16, IO::ByteFormat::BigEndian)
        elsif value <= UInt32::MAX
          io.write_byte(prefix | 26_u8)
          io.write_bytes(value.to_u32, IO::ByteFormat::BigEndian)
        else
          io.write_byte(prefix | 27_u8)
          io.write_bytes(value, IO::ByteFormat::BigEndian)
        end
      end

      # --- Decoder ---

      private def self.reject_trailing!(reader : SliceReader) : Nil
        raise DecodeError.new("#{reader.remaining} trailing bytes after CBOR payload") unless reader.remaining == 0
      end

      private def self.read_text(r : Pointer(SliceReader)) : Bytes
        read_text_body(r, r.value.read_byte)
      end

      private def self.read_optional_text(r : Pointer(SliceReader)) : Bytes?
        initial = r.value.read_byte
        initial == SIMPLE_NULL || initial == SIMPLE_UNDEFINED ? nil : read_text_body(r, initial)
      end

      private def self.read_text_body(r : Pointer(SliceReader), initial : UInt8) : Bytes
        raise DecodeError.new("Expected a CBOR text string") unless (initial >> 5) == MAJOR_TEXT
        slice = r.value.read_slice(read_length(r, initial & 0x1f_u8))
        raise DecodeError.new("Text string is not valid UTF-8") unless Unicode.valid?(slice)
        slice
      end

      private def self.read_value(r : Pointer(SliceReader), depth : Int32) : Value
        initial = r.value.read_byte
        ai = initial & 0x1f_u8

        case initial >> 5
        when MAJOR_UINT
          read_int64(r, ai)
        when MAJOR_NEGINT
          -1_i64 - read_int64(r, ai)
        when MAJOR_BYTES
          r.value.read_slice(read_length(r, ai)).dup
        when MAJOR_TEXT
          String.new(read_text_body(r, initial))
        when MAJOR_ARRAY
          raise DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
          len = read_length(r, ai)
          r.value.reserve(len)
          arr = Array(Value).new(Math.min(len, MAX_INITIAL_CAPACITY))
          len.times do
            r.value.unreserve(1)
            arr << read_value(r, depth - 1)
          end
          arr
        when MAJOR_MAP
          raise DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
          len = read_length(r, ai, min_item_bytes: 2)
          r.value.reserve(len * 2)
          map = Hash(String, Value).new(initial_capacity: Math.min(len, MAX_INITIAL_CAPACITY))
          len.times do
            r.value.unreserve(1)
            key = String.new(read_text(r))
            r.value.unreserve(1)
            map[key] = read_value(r, depth - 1)
          end
          raise DecodeError.new("CBOR map has duplicate keys") unless map.size == len
          map
        when MAJOR_TAG
          read_tagged(r, read_arg(r, ai), depth)
        else
          read_simple(r, initial)
        end
      end

      private def self.read_tagged(r : Pointer(SliceReader), tag : UInt64, depth : Int32) : Value
        case tag
        when TAG_DATETIME
          str = String.new(read_text(r))
          begin
            Time::Format::RFC_3339.parse(str)
          rescue Time::Format::Error | ArgumentError
            raise DecodeError.new("Invalid RFC 3339 datetime: #{str.inspect}")
          end
        when TAG_EPOCH
          read_epoch(r, depth)
        when TAG_SET
          raise DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
          arr = read_value(r, depth - 1).as?(Array(Value)) || raise DecodeError.new("CBOR set tag requires an array")
          set = Set(Value).new(initial_capacity: Math.min(arr.size, MAX_INITIAL_CAPACITY))
          arr.each { |item| set << item }
          set
        else
          # Dropping an unknown tag would change the value's meaning: a bignum, for
          # example, would be stored as plain bytes.
          raise DecodeError.new("Unsupported CBOR tag: #{tag}")
        end
      end

      private def self.read_epoch(r : Pointer(SliceReader), depth : Int32) : Time
        raise DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
        case seconds = read_value(r, depth - 1)
        when Int64
          Time.unix(seconds)
        when Float64
          Time.unix_ns((seconds * 1_000_000).round.to_i128 * 1000)
        else
          raise DecodeError.new("CBOR epoch tag requires a number")
        end
      rescue ArgumentError | OverflowError
        raise DecodeError.new("CBOR epoch time is out of range")
      end

      private def self.read_simple(r : Pointer(SliceReader), initial : UInt8) : Value
        case initial
        when SIMPLE_FALSE                  then false
        when SIMPLE_TRUE                   then true
        when SIMPLE_NULL, SIMPLE_UNDEFINED then nil
        when SIMPLE_F16                    then half_to_f64(r.value.read_u16_be)
        when SIMPLE_F32                    then r.value.read_f32_be.to_f64
        when SIMPLE_F64                    then r.value.read_f64_be
        else
          raise DecodeError.new("Unsupported CBOR simple value: 0x#{initial.to_s(16)}")
        end
      end

      # IEEE 754 binary16, which several encoders pick whenever it is lossless.
      private def self.half_to_f64(bits : UInt16) : Float64
        exponent = ((bits >> 10) & 0x1f).to_i32
        mantissa = (bits & 0x3ff).to_f64
        magnitude = case exponent
                    when  0 then Math.ldexp(mantissa, -24)
                    when 31 then mantissa == 0 ? Float64::INFINITY : Float64::NAN
                    else         Math.ldexp(mantissa + 1024, exponent - 25)
                    end
        bits & 0x8000 == 0 ? magnitude : -magnitude
      end

      private def self.read_int64(r : Pointer(SliceReader), ai : UInt8) : Int64
        n = read_arg(r, ai)
        raise DecodeError.new("Integer does not fit in a signed 64-bit value") if n > Int64::MAX
        n.to_i64
      end

      # Reads a string or collection length and checks it against the unreserved bytes
      # that are left, so forged lengths across nested containers can't trigger huge allocations.
      private def self.read_length(r : Pointer(SliceReader), ai : UInt8, min_item_bytes : Int32 = 1) : Int32
        n = read_arg(r, ai)
        raise DecodeError.new("Truncated CBOR payload") if n > r.value.available // min_item_bytes
        n.to_i32
      end

      private def self.read_arg(r : Pointer(SliceReader), ai : UInt8) : UInt64
        case ai
        when .<(24) then ai.to_u64
        when 24     then r.value.read_byte.to_u64
        when 25     then r.value.read_u16_be.to_u64
        when 26     then r.value.read_u32_be.to_u64
        when 27     then r.value.read_u64_be
        when 31     then raise DecodeError.new("Indefinite-length CBOR items are not supported")
        else             raise DecodeError.new("Malformed CBOR item header")
        end
      end
    end
  end
end
