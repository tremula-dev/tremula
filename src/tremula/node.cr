require "tremula/types"
require "tremula/errors"
require "./slab_allocator"
require "./flat_map"
require "./data/stream"
require "./data/sorted_set"
require "./data/bloom_filter"
require "./data/hyperloglog"
require "./data/time_series"
require "./data/bitmap"

module Tremula
  alias MapData = FlatMap(Node)
  alias ListData = Array(Node)
  alias SetData = Set(Value)

  alias NodeValue = String |
                    Bytes |
                    SlabHandle |
                    Int64 |
                    Float64 |
                    Bool |
                    Time |
                    MapData |
                    ListData |
                    SetData |
                    Data::StreamData |
                    Data::SortedSetData |
                    Data::BloomFilterData |
                    Data::HyperLogLogData |
                    Data::TimeSeriesData

  # A node in the hierarchical data tree: a scalar or a collection, with an optional
  # expiry that also applies to everything below it.
  #
  # `version` is the version of the last write to this node or anything below it.
  # `own_bytes` is what the node takes by itself, without its children, so that a
  # write only has to account for the nodes it touches.
  class Node
    # What the memory limit relies on. A spec compares these with what the process takes.
    NODE_OVERHEAD  = 144_i64
    MAP_BYTES      = 192_i64
    LIST_BYTES     = 112_i64
    ENTRY_OVERHEAD =  96_i64
    MEMBER_BYTES   =  56_i64

    property value : NodeValue
    property expires_at : Time?
    property idle_ttl_ms : Int64?
    property version : UInt64
    property own_bytes : Int64
    # The time of this node's entry in the expiry heap, if it has one.
    property queued_at : Time?

    def initialize(@value : NodeValue, @version : UInt64 = 1_u64, @expires_at : Time? = nil, @idle_ttl_ms : Int64? = nil)
      @own_bytes = compute_own_bytes
    end

    def self.new_map(version : UInt64 = 1_u64) : Node
      new(MapData.new, version: version)
    end

    def self.new_list(version : UInt64 = 1_u64) : Node
      new(ListData.new, version: version)
    end

    def self.new_set(version : UInt64 = 1_u64) : Node
      new(SetData.new, version: version)
    end

    def self.entry_bytes(key : String) : Int64
      ENTRY_OVERHEAD + key.bytesize
    end

    def self.entry_bytes(key_len : Int32) : Int64
      ENTRY_OVERHEAD + key_len
    end

    # What a member of a set takes.
    def self.member_bytes(member : Value) : Int64
      MEMBER_BYTES + ValueHelpers.estimate_bytes(member)
    end

    # Text and bytes are placed in `slab`. Nulls inside collections are dropped.
    def self.from_value(value : Value, slab : SlabAllocator, version : UInt64, expires_at : Time? = nil, idle_ttl_ms : Int64? = nil) : Node
      content : NodeValue = case value
      in Hash(String, Value)
        map = MapData.new(initial_capacity: value.size)
        value.each { |key, item| map[key] = from_value(item, slab, version) unless item.nil? }
        map
      in Array(Value)
        list = ListData.new(value.size)
        value.each { |item| list << from_value(item, slab, version) unless item.nil? }
        list
      in Set(Value)                 then value.dup
      in String                     then slab.alloc_string(value)
      in Bytes                      then slab.alloc(value)
      in Int64, Float64, Bool, Time then value
      in Nil
        raise ClientError.new("BADREQUEST", "null cannot be stored")
      end
      new(content, version: version, expires_at: expires_at, idle_ttl_ms: idle_ttl_ms)
    end

    # Recursively frees the off-heap memory of this subtree. Returns the bytes that
    # the whole subtree was accounted for.
    def release!(slab : SlabAllocator) : Int64
      total = @own_bytes
      case v = @value
      when SlabHandle then slab.free(v)
      when MapData    then v.each_value { |child| total += child.release!(slab) }
      when ListData   then v.each { |child| total += child.release!(slab) }
      end
      total
    end

    # Bytes of the whole subtree.
    def total_bytes : Int64
      total = @own_bytes
      case v = @value
      when MapData  then v.each_value { |child| total += child.total_bytes }
      when ListData then v.each { |child| total += child.total_bytes }
      end
      total
    end

    def expired?(now : Time = Time.utc) : Bool
      if exp = @expires_at
        exp <= now
      else
        false
      end
    end

    def map? : MapData?
      @value.as?(MapData)
    end

    def list? : ListData?
      @value.as?(ListData)
    end

    def set? : SetData?
      @value.as?(SetData)
    end

    def stream? : Data::StreamData?
      @value.as?(Data::StreamData)
    end

    def sorted_set? : Data::SortedSetData?
      @value.as?(Data::SortedSetData)
    end

    def bloom? : Data::BloomFilterData?
      @value.as?(Data::BloomFilterData)
    end

    def hll? : Data::HyperLogLogData?
      @value.as?(Data::HyperLogLogData)
    end

    def time_series? : Data::TimeSeriesData?
      @value.as?(Data::TimeSeriesData)
    end

    def type_name : String
      case @value
      when String                then "string"
      when Bytes                 then "bytes"
      when SlabHandle            then @value.as(SlabHandle).is_string? ? "string" : "bytes"
      when Int64                 then "integer"
      when Float64               then "float"
      when Bool                  then "boolean"
      when Time                  then "timestamp"
      when MapData               then "map"
      when ListData              then "list"
      when SetData               then "set"
      when Data::StreamData      then "stream"
      when Data::SortedSetData   then "zset"
      when Data::BloomFilterData then "bloom"
      when Data::HyperLogLogData then "hll"
      when Data::TimeSeriesData  then "ts"
      else                            "unknown"
      end
    end

    # The number of things in a collection, or the bytes of text and bytes.
    def size(now : Time) : Int64
      case v = @value
      when MapData
        count = 0_i64
        v.each_value { |child| count += 1 unless child.expired?(now) }
        count
      when SlabHandle                                   then v.len.to_i64
      when String, Bytes                                then v.bytesize.to_i64
      when ListData, SetData, Data::StreamData          then v.size.to_i64
      when Data::SortedSetData, Data::TimeSeriesData    then v.size.to_i64
      when Data::BloomFilterData, Data::HyperLogLogData then v.approx_bytes
      else                                                   0_i64
      end
    end

    # Materializes the node into a wire `Value`, without expired descendants.
    def to_value(now : Time = Time.utc) : Value
      return if expired?(now)

      case v = @value
      when MapData
        result = Hash(String, Value).new(initial_capacity: v.size)
        v.each { |k, child| result[k] = child.to_value(now) unless child.expired?(now) }
        result
      when ListData
        result = Array(Value).new(v.size)
        v.each do |child|
          if child.expired?(now)
            result << nil
          else
            result << child.to_value(now)
          end
        end
        result
      when SetData
        v.dup
      when Data::StreamData
        v.to_value
      when Data::SortedSetData
        v.to_value
      when Data::BloomFilterData
        v.to_value
      when Data::HyperLogLogData
        v.to_value
      when Data::TimeSeriesData
        v.to_value
      when SlabHandle
        v.to_value
      when String, Bytes, Int64, Float64, Bool, Time
        v
      end
    end

    def compute_own_bytes : Int64
      NODE_OVERHEAD + case v = @value
      in String, Bytes        then 32_i64 + v.bytesize
      in SlabHandle           then v.reserved_bytes
      in Int64, Float64, Time then 0_i64
      in Bool                 then 0_i64
      in MapData
        total = MAP_BYTES
        v.each { |key, _| total += Node.entry_bytes(key) }
        total
      in ListData then LIST_BYTES
      in SetData
        total = MAP_BYTES
        v.each { |item| total += Node.member_bytes(item) }
        total
      in Data::StreamData, Data::SortedSetData, Data::BloomFilterData, Data::HyperLogLogData, Data::TimeSeriesData
        v.approx_bytes
      end
    end
  end
end
