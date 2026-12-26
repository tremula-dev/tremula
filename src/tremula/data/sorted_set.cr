require "../types"

module Tremula
  module Data
    # Ranked/scored collection supporting O(1) score lookups and O(log N)
    # ordered insertion, rank queries, and range/score-range scans.
    # Works at any path in the tree for leaderboards, priority queues,
    # delayed job schedules, and geospatial indexes.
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
          cmp = @member.to_s <=> other.member.to_s
          return cmp if cmp != 0
          Item.type_rank(@member) <=> Item.type_rank(other.member)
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

      # A member is in the hash and in the ordered list.
      MEMBER_BYTES = 128_i64

      @scores : Hash(Value, Float64)
      @ordered : Array(Item)
      getter approx_bytes : Int64

      def initialize
        @scores = Hash(Value, Float64).new
        @ordered = Array(Item).new
        @approx_bytes = 96_i64
      end

      def size : Int64
        @scores.size.to_i64
      end

      def empty? : Bool
        @scores.empty?
      end

      # Adds or updates a member's score. Returns true if the member was newly added.
      def add(member : Value, score : Float64) : Bool
        if old_score = @scores[member]?
          return false if old_score == score
          remove_ordered(Item.new(old_score, member))
          @scores[member] = score
          insert_ordered(Item.new(score, member))
          false
        else
          @scores[member] = score
          insert_ordered(Item.new(score, member))
          @approx_bytes += MEMBER_BYTES + ValueHelpers.estimate_bytes(member)
          true
        end
      end

      def remove(member : Value) : Bool
        if old_score = @scores.delete(member)
          remove_ordered(Item.new(old_score, member))
          @approx_bytes = Math.max(96_i64, @approx_bytes - (MEMBER_BYTES + ValueHelpers.estimate_bytes(member)))
          true
        else
          false
        end
      end

      def score(member : Value) : Float64?
        @scores[member]?
      end

      def incr_by(member : Value, delta : Float64) : Float64
        new_score = (@scores[member]? || 0.0) + delta
        add(member, new_score)
        new_score
      end

      def rank(member : Value, reverse : Bool = false) : Int64?
        sc = @scores[member]? || return nil
        idx = find_index(Item.new(sc, member))
        return nil unless idx
        reverse ? (@ordered.size - 1 - idx).to_i64 : idx.to_i64
      end

      def range(start_idx : Int64 = 0_i64, stop_idx : Int64 = -1_i64, reverse : Bool = false) : Array(Item)
        n = @ordered.size.to_i64
        return Array(Item).new if n == 0

        s = start_idx < 0 ? n + start_idx : start_idx
        e = stop_idx < 0 ? n + stop_idx : stop_idx
        s = 0_i64 if s < 0
        e = n - 1 if e >= n
        return Array(Item).new if s > e || s >= n

        if reverse
          result = Array(Item).new((e - s + 1).to_i32)
          (s..e).each do |i|
            result << @ordered[(n - 1 - i).to_i32]
          end
          result
        else
          @ordered[s.to_i32..e.to_i32]
        end
      end

      def range_by_score(min : Float64, max : Float64, limit : Int32? = nil, reverse : Bool = false) : Array(Item)
        items = @ordered.select { |item| item.score >= min && item.score <= max }
        items.reverse! if reverse
        limit ? items.first(limit) : items
      end

      def pop_min(count : Int32 = 1) : Array(Item)
        popped = Array(Item).new
        count.times do
          break if @ordered.empty?
          item = @ordered.shift
          @scores.delete(item.member)
          @approx_bytes = Math.max(96_i64, @approx_bytes - (MEMBER_BYTES + ValueHelpers.estimate_bytes(item.member)))
          popped << item
        end
        popped
      end

      def pop_max(count : Int32 = 1) : Array(Item)
        popped = Array(Item).new
        count.times do
          break if @ordered.empty?
          item = @ordered.pop
          @scores.delete(item.member)
          @approx_bytes = Math.max(96_i64, @approx_bytes - (MEMBER_BYTES + ValueHelpers.estimate_bytes(item.member)))
          popped << item
        end
        popped
      end

      def to_value : Array(Value)
        @ordered.map { |item| item.to_value.as(Value) }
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

      private def insert_ordered(item : Item) : Nil
        idx = lower_bound(item)
        @ordered.insert(idx, item)
      end

      private def remove_ordered(item : Item) : Nil
        if idx = find_index(item)
          @ordered.delete_at(idx)
        end
      end

      private def lower_bound(target : Item) : Int32
        lo = 0
        hi = @ordered.size
        while lo < hi
          mid = (lo + hi) // 2
          if @ordered[mid] < target
            lo = mid + 1
          else
            hi = mid
          end
        end
        lo
      end

      private def find_index(target : Item) : Int32?
        idx = lower_bound(target)
        while idx < @ordered.size && @ordered[idx].score == target.score
          return idx if @ordered[idx].member == target.member
          idx += 1
        end
        nil
      end
    end
  end
end
