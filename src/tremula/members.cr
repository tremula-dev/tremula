require "tremula/types"
require "tremula/errors"

module Tremula
  # What can be in a set or a sorted set: which of them are the same, and in which order they are.
  module Members
    # Whether these are one member, like 1 and 1.0, or maps in any order. Unlike `==`, this doesn't round: 2**53 + 1 isn't
    # the same as 2.0**53. So those that are the same always hash to the same, too.
    def self.same?(a : Value, b : Value) : Bool
      case a
      when String  then b.is_a?(String) && a == b
      when Int64   then b.is_a?(Float64) ? same_number?(a, b) : b.is_a?(Int64) && a == b
      when Float64 then b.is_a?(Int64) ? same_number?(b, a) : b.is_a?(Float64) && a == b
      when Array(Value)
        return false unless b.is_a?(Array(Value)) && a.size == b.size
        a.each_with_index { |item, i| return false unless same?(item, b.unsafe_fetch(i)) }
        true
      when Hash(String, Value)
        return false unless b.is_a?(Hash(String, Value)) && a.size == b.size
        a.each { |key, item| return false unless b.has_key?(key) && same?(item, b[key]) }
        true
      when Set(Value)
        return false unless b.is_a?(Set(Value)) && a.size == b.size
        a.each { |item| return false unless b.includes?(item) }
        true
      else a == b
      end
    end

    private def self.same_number?(int : Int64, float : Float64) : Bool
      # The first rounds, and what is that large has no Int64.
      int == float && float < 9223372036854775808.0 && float.to_i64! == int
    end

    # The order of members with the same score, which has to be the same on each node, and after they were stored. So this
    # doesn't depend on the offset that a time was given with, because only the client that sent it knows that.
    def self.compare(a : Value, b : Value) : Int32
      return a <=> b if a.is_a?(String) && b.is_a?(String)
      # As their texts, see there.
      return a <=> b if a.is_a?(Time) && b.is_a?(Time)
      cmp = text(a) <=> text(b)
      cmp == 0 ? rank(a) <=> rank(b) : cmp
    end

    private def self.text(value : Value) : String
      case value
      when String then value
      when Time
        # With the fraction only if there is one. That comes after the full second, because a space comes before a dot.
        time = value.to_utc
        time.nanosecond == 0 ? time.to_s : time.to_s("%F %T.%N UTC")
      when Array(Value), Hash(String, Value), Set(Value) then String.build { |io| write(value, io) }
      else                                                    value.to_s
      end
    end

    # Like `inspect`, but with all times in UTC.
    private def self.write(value : Value, io : IO) : Nil
      case value
      when Time         then value.to_utc.inspect(io)
      when Array(Value) then list("[", value, "]", io) { |item| write(item, io) }
      when Set(Value)   then list("Set{", value, "}", io) { |item| write(item, io) }
      when Hash(String, Value)
        list("{", value, "}", io) do |(key, item)|
          key.inspect(io)
          io << " => "
          write(item, io)
        end
      else value.inspect(io)
      end
    end

    private def self.list(open : String, items, close : String, io : IO, &) : Nil
      io << open
      items.each_with_index do |item, i|
        io << ", " if i > 0
        yield item
      end
      io << close
    end

    private def self.rank(value : Value) : Int32
      case value
      in Nil                 then 0
      in Bool                then 1
      in Int64               then 2
      in Float64             then 3
      in String              then 4
      in Bytes               then 5
      in Time                then 6
      in Array(Value)        then 7
      in Hash(String, Value) then 8
      in Set(Value)          then 9
      end
    end

    # NaN isn't the same as itself, so it could never be found again, and so not be removed or undone either.
    def self.check(member : Value) : Nil
      raise ClientError.new("BADREQUEST", "NaN can't be a member") if nan?(member)
    end

    # For what becomes a set as a whole.
    def self.check_all(set : Set(Value)) : Nil
      set.each { |member| check(member) }
    end

    # For what is stored, which may have sets in it.
    def self.check_sets(value : Value) : Nil
      case value
      when Hash(String, Value) then value.each_value { |item| check_sets(item) }
      when Array(Value)        then value.each { |item| check_sets(item) }
      when Set(Value)          then check_all(value)
      end
    end

    private def self.nan?(value : Value) : Bool
      case value
      when Float64                  then value.nan?
      when Array(Value), Set(Value) then value.any? { |item| nan?(item) }
      when Hash(String, Value)      then value.any? { |_, item| nan?(item) }
      else                               false
      end
    end
  end
end
