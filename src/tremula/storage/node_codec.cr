require "../node"
require "../objects/work"
require "tremula/wire/codec"

module Tremula
  module Storage
    # Lossless form of a node and everything below it, as used in slot snapshots:
    # `[tag, version, expires_at, idle_ttl_ms, payload]`.
    #
    # Provides both `Value`-based `encode`/`decode` (used by rollback/tests) and
    # direct streaming CBOR `encode_cbor`/`decode_cbor` + `decode_value_node`
    # (eliminating giant intermediate `Hash`/`Array`/`String` trees on Boehm GC).
    module NodeCodec
      # Expired nodes are included. Whether they are still there makes no difference to
      # what later writes do, but only the caller knows if the time is authoritative.
      def self.encode(node : Node) : Value
        tag, payload = case v = node.value
                       in MapData
                         map = Hash(String, Value).new(initial_capacity: v.size)
                         v.each { |key, child| map[key] = encode(child) }
                         {"map", map}
                       in ListData              then {"list", v.map { |child| encode(child) }}
                       in SetData               then {"set", v.dup}
                       in Data::StreamData      then {"stream", v.to_snapshot}
                       in Data::SortedSetData   then {"zset", v.to_snapshot}
                       in Data::BloomFilterData then {"bloom", v.to_snapshot}
                       in Data::HyperLogLogData then {"hll", v.to_snapshot}
                       in Data::TimeSeriesData  then {"ts", v.to_snapshot}
                       in SlabHandle            then {"scalar", v.to_value}
                       in String, Bytes, Int64, Float64, Bool, Time
                         {"scalar", v}
                       end
        [tag.as(Value), node.version.to_i64, node.expires_at, node.idle_ttl_ms, payload.as(Value)] of Value
      end

      # Writes what `Wire::Codec.encode_value(node.to_value(now), io)` would, without copying it first.
      # Before it does much, it tells `work` how much that is.
      def self.encode_value_of(node : Node, now : Time, io : IO, work : Objects::Work? = nil) : Nil
        return Wire::Codec.encode_value(nil, io) if node.expired?(now)
        case content = node.value
        when MapData
          work.try(&.pay_for(node))
          count = 0
          content.each { |_, child| count += 1 unless child.expired?(now) }
          Wire::Codec.write_head(io, Wire::Codec::MAJOR_MAP, count.to_u64)
          content.each do |key, child|
            next if child.expired?(now)
            work.try(&.pay(key.bytesize // Objects::Work::BYTES))
            Wire::Codec.write_text(io, key)
            encode_value_of(child, now, io, work)
          end
        when ListData
          work.try(&.pay_for(node))
          Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, content.size.to_u64)
          content.each { |child| encode_value_of(child, now, io, work) }
        when SlabHandle
          work.try(&.pay(content.len // Objects::Work::BYTES))
          Wire::Codec.encode_slab_handle(content, io)
        else
          work.try(&.pay_for(node))
          Wire::Codec.encode_value(node.to_value(now), io)
        end
      end

      # Streams `[tag, version, expires_at, idle_ttl_ms, payload]` directly to CBOR
      # without building an intermediate `Value` tree or copying `SlabHandle`s to heap.
      def self.encode_cbor(node : Node, io : IO) : Nil
        Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, 5_u64)
        v = node.value
        tag = case v
              in MapData               then "map"
              in ListData              then "list"
              in SetData               then "set"
              in Data::StreamData      then "stream"
              in Data::SortedSetData   then "zset"
              in Data::BloomFilterData then "bloom"
              in Data::HyperLogLogData then "hll"
              in Data::TimeSeriesData  then "ts"
              in SlabHandle, String, Bytes, Int64, Float64, Bool, Time
                "scalar"
              end
        Wire::Codec.write_text(io, tag)
        Wire::Codec.encode_value(node.version.to_i64, io)
        Wire::Codec.encode_value(node.expires_at, io)
        Wire::Codec.encode_value(node.idle_ttl_ms, io)

        case v
        in MapData
          Wire::Codec.write_head(io, Wire::Codec::MAJOR_MAP, v.size.to_u64)
          v.each do |key, child|
            Wire::Codec.write_text(io, key)
            encode_cbor(child, io)
          end
        in ListData
          Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, v.size.to_u64)
          v.each { |child| encode_cbor(child, io) }
        in SetData
          Wire::Codec.encode_value(v, io)
        in Data::StreamData      then Wire::Codec.encode_value(v.to_snapshot, io)
        in Data::SortedSetData   then Wire::Codec.encode_value(v.to_snapshot, io)
        in Data::BloomFilterData then Wire::Codec.encode_value(v.to_snapshot, io)
        in Data::HyperLogLogData then Wire::Codec.encode_value(v.to_snapshot, io)
        in Data::TimeSeriesData  then Wire::Codec.encode_value(v.to_snapshot, io)
        in SlabHandle            then Wire::Codec.encode_slab_handle(v, io)
        in String, Bytes, Int64, Float64, Bool, Time
          Wire::Codec.encode_value(v, io)
        end
      end

      # Streams `[tag, version, expires_at, idle_ttl_ms, payload]` directly from CBOR
      # into `Node` + `FlatMap` + `SlabAllocator` without intermediate `Hash`/`Array`/`String`s.
      def self.decode_cbor(r : Pointer(Wire::SliceReader), slab : SlabAllocator, depth : Int32 = Wire::Codec::MAX_DEPTH) : Node
        raise Error.new("Invalid node in snapshot: nested too deeply") if depth <= 0
        initial = r.value.read_byte
        unless (initial >> 5) == Wire::Codec::MAJOR_ARRAY
          raise Error.new("Invalid node in snapshot: expected array")
        end
        len = Wire::Codec.read_length_from(r, initial & 0x1f_u8)
        raise Error.new("Invalid node in snapshot: expected 5 elements, got #{len}") unless len == 5
        r.value.reserve(5)

        r.value.unreserve(1)
        tag = Wire::Codec.read_text_from(r)
        r.value.unreserve(1)
        version = Wire::Codec.read_value_from(r, depth - 1).as(Int64).to_u64
        r.value.unreserve(1)
        expires_at = Wire::Codec.read_value_from(r, depth - 1).as(Time?)
        r.value.unreserve(1)
        idle_ttl_ms = Wire::Codec.read_value_from(r, depth - 1).as(Int64?)
        r.value.unreserve(1)

        value : NodeValue = if tag == "map".to_slice
          decode_cbor_map(r, slab, depth - 1)
        elsif tag == "list".to_slice
          decode_cbor_list(r, slab, depth - 1)
        elsif tag == "scalar".to_slice
          decode_cbor_scalar(r, slab, depth - 1)
        elsif tag == "set".to_slice
          Wire::Codec.read_value_from(r, depth - 1).as(Set(Value))
        elsif tag == "stream".to_slice
          Data::StreamData.from_snapshot(Wire::Codec.read_value_from(r, depth - 1).as(Hash(String, Value)))
        elsif tag == "zset".to_slice
          Data::SortedSetData.from_snapshot(Wire::Codec.read_value_from(r, depth - 1).as(Array(Value)))
        elsif tag == "bloom".to_slice
          Data::BloomFilterData.from_snapshot(Wire::Codec.read_value_from(r, depth - 1).as(Hash(String, Value)))
        elsif tag == "hll".to_slice
          Data::HyperLogLogData.from_snapshot(Wire::Codec.read_value_from(r, depth - 1).as(Hash(String, Value)))
        elsif tag == "ts".to_slice
          Data::TimeSeriesData.from_snapshot(Wire::Codec.read_value_from(r, depth - 1).as(Hash(String, Value)))
        else
          raise Error.new("Unknown node tag in snapshot: #{String.new(tag).inspect}")
        end

        Node.new(value, version: version, expires_at: expires_at, idle_ttl_ms: idle_ttl_ms)
      rescue ex : TypeCastError | IndexError | KeyError | Wire::DecodeError | ::Crystable::CBOR::DecodeError
        raise Error.new("Invalid node in snapshot: #{ex.message}")
      end

      private def self.decode_cbor_map(r : Pointer(Wire::SliceReader), slab : SlabAllocator, depth : Int32) : MapData
        raise Error.new("Invalid map in snapshot: nested too deeply") if depth <= 0
        initial = r.value.read_byte
        unless (initial >> 5) == Wire::Codec::MAJOR_MAP
          raise Error.new("Invalid map in snapshot")
        end
        len = Wire::Codec.read_length_from(r, initial & 0x1f_u8, min_item_bytes: 2)
        r.value.reserve(len * 2)
        map = MapData.new(initial_capacity: Math.min(len, Wire::Codec::MAX_INITIAL_CAPACITY))
        begin
          len.times do
            r.value.unreserve(1)
            key = KeyIntern.intern_bytes(Wire::Codec.read_text_from(r))
            r.value.unreserve(1)
            map[key] = decode_cbor(r, slab, depth - 1)
          end
        rescue ex
          map.each_value(&.release!(slab))
          raise ex
        end
        raise Error.new("Duplicate keys in snapshot map") unless map.size == len
        map
      end

      private def self.decode_cbor_list(r : Pointer(Wire::SliceReader), slab : SlabAllocator, depth : Int32) : ListData
        raise Error.new("Invalid list in snapshot: nested too deeply") if depth <= 0
        initial = r.value.read_byte
        unless (initial >> 5) == Wire::Codec::MAJOR_ARRAY
          raise Error.new("Invalid list in snapshot")
        end
        len = Wire::Codec.read_length_from(r, initial & 0x1f_u8)
        r.value.reserve(len)
        list = ListData.new(Math.min(len, Wire::Codec::MAX_INITIAL_CAPACITY))
        begin
          len.times do
            r.value.unreserve(1)
            list << decode_cbor(r, slab, depth - 1)
          end
        rescue ex
          list.each(&.release!(slab))
          raise ex
        end
        list
      end

      private def self.decode_cbor_scalar(r : Pointer(Wire::SliceReader), slab : SlabAllocator, depth : Int32) : NodeValue
        initial = r.value.read_byte
        ai = initial & 0x1f_u8
        case initial >> 5
        when Wire::Codec::MAJOR_TEXT
          slab.alloc(Wire::Codec.read_text_body_from(r, initial), is_string: true)
        when Wire::Codec::MAJOR_BYTES
          slab.alloc(r.value.read_slice(Wire::Codec.read_length_from(r, ai)), is_string: false)
        when Wire::Codec::MAJOR_UINT
          Wire::Codec.read_int64_from(r, ai)
        when Wire::Codec::MAJOR_NEGINT
          -1_i64 - Wire::Codec.read_int64_from(r, ai)
        when Wire::Codec::MAJOR_TAG
          val = Wire::Codec.read_tagged_from(r, Wire::Codec.read_arg_from(r, ai), depth)
          val.is_a?(Time) ? val : raise Error.new("Invalid scalar in snapshot")
        else
          val = Wire::Codec.read_simple_from(r, initial)
          case val
          when Bool, Float64 then val
          else                    raise Error.new("Invalid scalar in snapshot")
          end
        end
      end

      # Decodes a raw CBOR value payload (from `SET`) directly into a `Node` tree,
      # placing text/bytes straight into off-heap `slab` and interning map keys via
      # `KeyIntern` without allocating intermediate `Hash`/`Array`/`String` objects.
      def self.decode_value_node(
        bytes : Bytes,
        slab : SlabAllocator,
        version : UInt64,
        expires_at : Time? = nil,
        idle_ttl_ms : Int64? = nil,
        max_depth : Int32 = Wire::Codec::MAX_REQUEST_DEPTH,
      ) : Node
        reader = Wire::SliceReader.new(bytes)
        node = read_value_node(pointerof(reader), slab, version, max_depth)
        Wire::Codec.reject_trailing_from!(reader)
        unless node
          raise ClientError.new("BADREQUEST", "null cannot be stored")
        end
        node.expires_at = expires_at
        node.idle_ttl_ms = idle_ttl_ms
        node
      end

      private def self.read_value_node(r : Pointer(Wire::SliceReader), slab : SlabAllocator, version : UInt64, depth : Int32) : Node?
        initial = r.value.read_byte
        ai = initial & 0x1f_u8
        case initial >> 5
        when Wire::Codec::MAJOR_UINT
          Node.new(Wire::Codec.read_int64_from(r, ai), version: version)
        when Wire::Codec::MAJOR_NEGINT
          Node.new(-1_i64 - Wire::Codec.read_int64_from(r, ai), version: version)
        when Wire::Codec::MAJOR_BYTES
          slice = r.value.read_slice(Wire::Codec.read_length_from(r, ai))
          Node.new(slab.alloc(slice, is_string: false), version: version)
        when Wire::Codec::MAJOR_TEXT
          slice = Wire::Codec.read_text_body_from(r, initial)
          Node.new(slab.alloc(slice, is_string: true), version: version)
        when Wire::Codec::MAJOR_ARRAY
          raise Wire::DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
          len = Wire::Codec.read_length_from(r, ai)
          r.value.reserve(len)
          list = ListData.new(Math.min(len, Wire::Codec::MAX_INITIAL_CAPACITY))
          begin
            len.times do
              r.value.unreserve(1)
              if child = read_value_node(r, slab, version, depth - 1)
                list << child
              end
            end
          rescue ex
            list.each(&.release!(slab))
            raise ex
          end
          Node.new(list, version: version)
        when Wire::Codec::MAJOR_MAP
          raise Wire::DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
          len = Wire::Codec.read_length_from(r, ai, min_item_bytes: 2)
          r.value.reserve(len * 2)
          map = MapData.new(initial_capacity: Math.min(len, Wire::Codec::MAX_INITIAL_CAPACITY))
          null_keys : Set(String)? = nil
          begin
            len.times do
              r.value.unreserve(1)
              key = KeyIntern.intern_bytes(Wire::Codec.read_text_from(r))
              r.value.unreserve(1)
              if map.has_key?(key) || null_keys.try(&.includes?(key))
                raise Wire::DecodeError.new("CBOR map has duplicate keys")
              end
              if child = read_value_node(r, slab, version, depth - 1)
                map[key] = child
              else
                (null_keys ||= Set(String).new) << key
              end
            end
          rescue ex
            map.each_value(&.release!(slab))
            raise ex
          end
          Node.new(map, version: version)
        when Wire::Codec::MAJOR_TAG
          val = Wire::Codec.read_tagged_from(r, Wire::Codec.read_arg_from(r, ai), depth)
          case val
          when Time then Node.new(val, version: version)
          when Set(Value)
            Members.check_all(val)
            Node.new(val, version: version)
          else raise Wire::DecodeError.new("Unsupported CBOR tag value")
          end
        else
          val = Wire::Codec.read_simple_from(r, initial)
          case val
          when Nil           then nil
          when Bool, Float64 then Node.new(val, version: version)
          else                    raise Wire::DecodeError.new("Unsupported CBOR simple value")
          end
        end
      end

      # Raises `Error` if `raw` is not something `encode` returned.
      def self.decode(raw : Value, slab : SlabAllocator) : Node
        tag, version, expires_at, idle_ttl_ms, payload = raw.as(Array(Value))
        value : NodeValue = case tag
        when "map"
          source = payload.as(Hash(String, Value))
          map = MapData.new(initial_capacity: source.size)
          source.each { |key, child| map[key] = decode(child, slab) }
          map
        when "list"   then payload.as(Array(Value)).map { |child| decode(child, slab) }
        when "set"    then payload.as(Set(Value))
        when "stream" then Data::StreamData.from_snapshot(payload.as(Hash(String, Value)))
        when "zset"   then Data::SortedSetData.from_snapshot(payload.as(Array(Value)))
        when "bloom"  then Data::BloomFilterData.from_snapshot(payload.as(Hash(String, Value)))
        when "hll"    then Data::HyperLogLogData.from_snapshot(payload.as(Hash(String, Value)))
        when "ts"     then Data::TimeSeriesData.from_snapshot(payload.as(Hash(String, Value)))
        when "scalar"
          case payload
          when String                     then slab.alloc_string(payload)
          when Bytes                      then slab.alloc(payload)
          when Int64, Float64, Bool, Time then payload
          else                                 raise Error.new("Invalid scalar in snapshot")
          end
        else
          raise Error.new("Unknown node tag in snapshot: #{tag.inspect}")
        end
        Node.new(value, version: version.as(Int64).to_u64, expires_at: expires_at.as(Time?), idle_ttl_ms: idle_ttl_ms.as(Int64?))
      rescue ex : TypeCastError | IndexError | KeyError
        raise Error.new("Invalid node in snapshot: #{ex.message}")
      end
    end
  end
end
