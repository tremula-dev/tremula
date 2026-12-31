require "sorted-set"
require "tremula/types"
require "../keep_order"
require "../members"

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
          Members.compare(@member, other.member)
        end

        def to_value : Hash(String, Value)
          h = Hash(String, Value).new(initial_capacity: 2)
          h["member"] = @member
          h["score"] = @score
          h
        end
      end

      # A member lives in the hash table and compact order-statistic skip list.
      MEMBER_BYTES = 160_i64

      @set : SortedSet::Set(Value, Float64)
      getter approx_bytes : Int64

      def initialize
        @set = SortedSet::Set(Value, Float64).new { |a, b| Members.compare(a, b) }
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
