require "tremula/types"
require "tremula/errors"
require "tremula/cluster/write_id"

module Tremula
  module Cluster
    # The results of the latest writes to a slot. Part of the slot's data: all copies have
    # the same, because it only depends on the recorded writes and their times.
    class WriteHistory
      # How long a session is remembered after its last write to the slot, unless there are
      # too many others.
      RETENTION    = 1.hour
      MAX_SESSIONS = 4096
      # For clients that never say what has been answered. More than this can't be on their
      # way on one connection.
      MAX_RESULTS = 65_536

      record Result, seq : Int64, response : Value

      # Numbers of which most are consecutive.
      class NumberSet
        # The oldest ones are forgotten if there are more gaps than this.
        MAX_RANGES = 256

        # In ascending order, with gaps between them.
        @ranges = Array({Int64, Int64}).new

        def add(number : Int64) : Nil
          first, last = @ranges.last? || {0_i64, 0_i64}
          if @ranges.empty? || number > last + 1
            @ranges << {number, number}
            @ranges.shift if @ranges.size > MAX_RANGES
          elsif number == last + 1
            @ranges[-1] = {first, number}
          else
            insert(number)
          end
        end

        private def insert(number : Int64) : Nil
          index = @ranges.bsearch_index { |range, _| range[1] >= number - 1 } || return
          first, last = @ranges[index]
          if number < first - 1
            @ranges.insert(index, {number, number})
            return
          end
          first, last = Math.min(first, number), Math.max(last, number)
          if (following = @ranges[index + 1]?) && following[0] == last + 1
            last = following[1]
            @ranges.delete_at(index + 1)
          end
          @ranges[index] = {first, last}
        end

        # Whether it may have had the number, but can't tell any more.
        def forgotten?(number : Int64) : Bool
          @ranges.size >= MAX_RANGES && number < @ranges.first[0]
        end

        def includes?(number : Int64) : Bool
          range = @ranges.bsearch { |candidate| candidate[1] >= number }
          !range.nil? && range[0] <= number
        end

        def to_value : Value
          @ranges.flat_map { |first, last| [first.as(Value), last.as(Value)] }
        end

        def load(value : Value) : Nil
          @ranges = value.as(Array(Value)).each_slice(2).map { |(first, last)| {first.as(Int64), last.as(Int64)} }.to_a
        end
      end

      private class Session
        property used_at : Time
        property oldest = 0_i64
        getter results = Hash(Int64, Result).new
        getter applied = NumberSet.new

        def initialize(@used_at : Time)
        end
      end

      # Least recently used first.
      @sessions = Hash(String, Session).new

      # The result of a write that has been applied already. Raises if it was answered so
      # long ago that the result is gone.
      def find(id : WriteId) : Result?
        session = @sessions[id.session]? || return nil
        if result = session.results[id.number]?
          return result
        end
        raise ClientError.new("ERR", "This write has been answered before") if id.number < session.oldest
        nil
      end

      # Whether a write has been applied, even if its result is gone. That is remembered for as
      # long as the session.
      def applied?(id : WriteId) : Bool
        @sessions[id.session]?.try(&.applied.includes?(id.number)) || false
      end

      # Whether a write that was first made at `time` may have been applied without a trace of
      # that being left.
      def forgotten?(id : WriteId, time : Time, now : Time) : Bool
        if session = @sessions[id.session]?
          return session.applied.forgotten?(id.number)
        end
        return true if now - time > RETENTION
        @sessions.size >= MAX_SESSIONS && @sessions.first_value.used_at > time
      end

      def add(id : WriteId, seq : Int64, response : Value, time : Time) : Nil
        while (stalest = @sessions.first_value?) && time - stalest.used_at > RETENTION
          @sessions.shift
        end
        session = latest(id.session, time)
        session.used_at = time
        if id.oldest > session.oldest
          session.oldest = id.oldest
          session.results.reject! { |number, _| number < id.oldest }
        end
        session.applied.add(id.number)
        return if id.number < session.oldest
        session.results[id.number] = Result.new(seq, response)
        if session.results.size > MAX_RESULTS
          number, _ = session.results.shift
          session.oldest = Math.max(session.oldest, number + 1)
        end
      end

      # The session, as the most recently used one.
      private def latest(name : String, time : Time) : Session
        return @sessions.last_value if @sessions.last_key? == name
        session = @sessions.delete(name) || Session.new(time)
        @sessions.shift if @sessions.size >= MAX_SESSIONS
        @sessions[name] = session
      end

      def clear : Nil
        @sessions.clear
      end

      def to_value : Value
        @sessions.map do |name, session|
          results = session.results.map { |number, result| ([number, result.seq, result.response] of Value).as(Value) }
          ([name, session.used_at, session.oldest, results, session.applied.to_value] of Value).as(Value)
        end
      end

      def load(value : Value) : Nil
        clear
        value.as(Array(Value)).each do |raw|
          name, used_at, oldest, results, applied = raw.as(Array(Value))
          session = Session.new(used_at.as(Time))
          session.oldest = oldest.as(Int64)
          results.as(Array(Value)).each do |item|
            number, seq, response = item.as(Array(Value))
            session.results[number.as(Int64)] = Result.new(seq.as(Int64), response)
          end
          session.applied.load(applied)
          @sessions[name.as(String)] = session
        end
      end
    end
  end
end
