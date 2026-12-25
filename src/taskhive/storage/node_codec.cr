require "../node"

module TaskHive
  module Storage
    # Lossless form of a node and everything below it, as used in slot snapshots:
    # `[tag, version, expires_at, idle_ttl_ms, payload]`.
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
