require "sorted-set"
require "tremula/types"
require "../keep_order"

module Tremula
  module Data
    # Ranked/scored collection backed by `SortedSet::Set` (`algo-cr/sorted-set`)
    # for O(1) score lookups and O(log N) ordered insertion, removal, rank
    # queries, and range/score-range scans via a compact order-statistic skip list.
    class SortedSetData
      struct Item
        include Comparable(Item)

        getter score : Float64
        getter member : Value

        def initialize(@score : Float64, @member : Value)
        end

        def <=>(other : Item) : Int32
          cmp = (@score <=> other.score) || 0
          return cmp if cmp != 0
          SortedSetData.compare_members(@member, other.member)
        end

        def self.type_rank(value : Value) : Int32
          case value
          when Nil                 then 0
          when Bool                then 1
          when Int64               then 2
          when Float64             then 3
          when String              then 4
          when Bytes               then 5
          when Time                then 6
          when Array(Value)        then 7
          when Hash(String, Value) then 8
          when Set(Value)          then 9
          else                          10
          end
        end

        def to_value : Hash(String, Value)
          h = Hash(String, Value).new(initial_capacity: 2)
          h["member"] = @member
          h["score"] = @score
          h
        end
      end

      def self.compare_members(a : Value, b : Value) : Int32
        if a.is_a?(String) && b.is_a?(String)
          return a <=> b
        end
        # The text of a time has no fractions of a second.
        return a <=> b if a.is_a?(Time) && b.is_a?(Time)
        cmp = a.to_s <=> b.to_s
        return cmp if cmp != 0
        Item.type_rank(a) <=> Item.type_rank(b)
      end

      # A member lives in the hash table and compact order-statistic skip list.
      MEMBER_BYTES = 160_i64

      @set : SortedSet::Set(Value, Float64)
      getter approx_bytes : Int64

      def initialize
        @set = SortedSet::Set(Value, Float64).new { |a, b| SortedSetData.compare_members(a, b) }
        @approx_bytes = 96_i64
      end

      def size : Int64
        @set.size.to_i64
      end

      def empty? : Bool
        @set.empty?
      end

      # The member as it is stored. 1 and 1.0 are the same member, and so are maps in any order, but their texts
      # differ, by which members with the same score are ordered. So nothing but this may be looked for there.
      def stored(member : Value) : Value
        # These are only equal if they are the same.
        return member if member.is_a?((String | Bytes | Bool)?)
        @set.@scores.tremula_stored(member)
      end

      # Adds or updates a member's score. Returns true if the member was newly added.
      def add(member : Value, score : Float64) : Bool
        member = stored(member)
        added = @set.add(member, score)
        @approx_bytes += MEMBER_BYTES + ValueHelpers.estimate_bytes(member) if added
        added
      end

      def remove(member : Value) : Bool
        member = stored(member)
        if @set.remove(member)
          @approx_bytes = Math.max(96_i64, @approx_bytes - (MEMBER_BYTES + ValueHelpers.estimate_bytes(member)))
          true
        else
          false
        end
      end

      def score(member : Value) : Float64?
        @set.score(member)
      end

      def incr_by(member : Value, delta : Float64) : Float64
        member = stored(member)
        existed = @set.includes?(member)
        new_score = @set.incr_by(member, delta)
        @approx_bytes += MEMBER_BYTES + ValueHelpers.estimate_bytes(member) unless existed
        new_score
      end

      def rank(member : Value, reverse : Bool = false) : Int64?
        @set.rank(stored(member), reverse: reverse).try(&.to_i64)
      end

      def range(start_idx : Int64 = 0_i64, stop_idx : Int64 = -1_i64, reverse : Bool = false) : Array(Item)
        result = Array(Item).new
        @set.each_range(start_idx.to_i32, stop_idx.to_i32, reverse: reverse) do |entry|
          result << Item.new(entry.score, entry.member)
        end
        result
      end

      def range_by_score(min : Float64, max : Float64, limit : Int32? = nil, reverse : Bool = false) : Array(Item)
        result = Array(Item).new
        @set.each_by_score(min, max, reverse: reverse, limit: limit) do |entry|
          result << Item.new(entry.score, entry.member)
        end
        result
      end

      def pop_min(count : Int32 = 1) : Array(Item)
        popped = @set.pop_min(count)
        popped.map do |entry|
          @approx_bytes = Math.max(96_i64, @approx_bytes - (MEMBER_BYTES + ValueHelpers.estimate_bytes(entry.member)))
          Item.new(entry.score, entry.member)
        end
      end

      def pop_max(count : Int32 = 1) : Array(Item)
        popped = @set.pop_max(count)
        popped.map do |entry|
          @approx_bytes = Math.max(96_i64, @approx_bytes - (MEMBER_BYTES + ValueHelpers.estimate_bytes(entry.member)))
          Item.new(entry.score, entry.member)
        end
      end

      def to_value : Array(Value)
        result = Array(Value).new(@set.size)
        @set.each do |entry|
          result << Item.new(entry.score, entry.member).to_value.as(Value)
        end
        result
      end

      def to_snapshot : Array(Value)
        to_value
      end

      def self.from_snapshot(data : Array(Value)) : SortedSetData
        zs = new
        data.each do |entry|
          if h = entry.as?(Hash(String, Value))
            if score = ValueHelpers.as_float64(h["score"]?)
              zs.add(h["member"]?, score)
            end
          end
        end
        zs
      end
    end
  end
end
