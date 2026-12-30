require "random/secure"
require "awsm-component-runtime"
require "./change"

module Tremula
  module Objects
    # A call of a class that is running, as its host functions see it. The slot is locked.
    class Invocation
      # Where the result of a host function goes, a `result` whose first case is what they say it is.
      alias Result = Awsm::Component::DirectValue

      # What a method can't be told by an error, because the class would have to be ignoring its limits.
      class LimitError < Exception
      end

      # A call must not change more than this, because it has to fit into a frame for the replicas.
      MAX_CHANGE_BYTES = 4 * 1024 * 1024
      MAX_CHANGES      = 10_000

      getter changes = Array(Change).new
      getter now : Time
      # The name of the token of whoever asked for it.
      getter caller : String?

      # Who may look at what, and change it.
      enum Access
        # A method, or something that expires.
        Change
        # A gate that decides about a change, which it can compare with what was before.
        Compare
        # A gate that decides whether something may happen.
        Read
      end

      def initialize(@shard : Shard, @object : Shard::Path, @now : Time, @deadline : Time::Instant, @caller : String? = nil, @access : Access = Access::Change)
        @bytes = 0
      end

      # Runs the block with the data as it was before the change that has to be judged.
      def before(& : -> Nil) : Nil
        raise ClientError.new("BADREQUEST", "Only check-change has something from before") unless @access.compare?
        @shard.as_before { yield }
      end

      def check_time : Nil
        raise LimitError.new("the call takes too long") if Time.instant > @deadline
      end

      def get(path : String, result : Result) : Nil
        @shard.inspect_within(resolve(path), @now) do |node|
          result.write_case(0)
          node ? Values.write(result.payload, node, @now) : Values.write(result.payload, nil)
        end
      end

      def exists(path : String, result : Result) : Nil
        @shard.inspect_within(resolve(path), @now) { |node| result.write_case(0, !node.nil?) }
      end

      def children(path : String, result : Result) : Nil
        @shard.inspect_within(resolve(path), @now) do |node|
          result.write_case(0)
          next unless children = node.try(&.map?)
          names = result.payload
          count = 0
          children.each { |_, child| count += 1 unless child.expired?(@now) }
          names.allocate(count)
          i = 0
          children.each do |key, child|
            next if child.expired?(@now)
            names[i].write(key)
            i += 1
          end
        end
      end

      def kind(path : String, result : Result) : Nil
        @shard.inspect_within(resolve(path), @now) { |node| result.write_case(0, node ? node.type_name : "none") }
      end

      def size(path : String, result : Result) : Nil
        @shard.inspect_within(resolve(path), @now) { |node| result.write_case(0, node ? node.size(@now).to_u64 : 0_u64) }
      end

      def ttl(path : String, result : Result) : Nil
        there, expires_at = @shard.expiry_within(resolve(path), @now)
        ms = !there ? -2_i64 : expires_at ? (expires_at - @now).total_milliseconds.ceil.to_i64 : -1_i64
        result.write_case(0, ms)
      end

      def set(path : String, value : Value, ttl_ms : Int64?, result : Result) : Nil
        check_writable
        raise ClientError.new("BADREQUEST", "null can't be stored") if value.nil?
        expires_at = expiry(ttl_ms)
        segments = resolve(path)
        @shard.put_within(segments, value, expires_at, @now)
        note(Change.new(:put, path, value, expires_at))
        result.write_case(0)
      end

      def add(path : String, delta : Int64, result : Result) : Nil
        check_writable
        segments = resolve(path)
        old = @shard.inspect_within(segments, @now) do |node|
          next 0_i64 unless node
          node.value.as?(Int64) || raise WrongTypeError.new("The value is a #{node.type_name}, not an integer")
        end
        sum = old &+ delta
        raise ClientError.new("ERR", "The result does not fit in a 64-bit integer") if (delta >= 0) != (sum >= old)
        @shard.assign_within(segments, sum, @now)
        note(Change.new(:assign, path, sum))
        result.write_case(0, sum)
      end

      def delete(path : String, result : Result) : Nil
        check_writable
        there = @shard.remove_within(resolve(path), @now)
        note(Change.new(:remove, path)) if there
        result.write_case(0, there)
      end

      def expire(path : String, ttl_ms : Int64?, result : Result) : Nil
        check_writable
        expires_at = expiry(ttl_ms)
        there = @shard.expire_within(resolve(path), expires_at, @now)
        note(Change.new(:expire, path, nil, expires_at)) if there
        result.write_case(0, there)
      end

      def random_id : String
        Random::Secure.hex(16)
      end

      private def check_writable : Nil
        raise ClientError.new("READ-ONLY", "Gates can't change anything") unless @access.change?
      end

      private def resolve(path : String) : Shard::Path
        path.empty? ? @object : @object + Objects.relative(path)
      end

      private def expiry(ttl_ms : Int64?) : Time?
        return nil unless ttl_ms
        raise ClientError.new("BADREQUEST", "ttl-ms must be between 1 and #{Shard::MAX_TTL_MS}") unless 1 <= ttl_ms <= Shard::MAX_TTL_MS
        # Not everything that has to be the same on all nodes can hold nanoseconds.
        Time.unix_ms(@now.to_unix_ms + ttl_ms)
      end

      private def note(change : Change) : Nil
        @bytes += 32 + change.path.bytesize + ValueHelpers.estimate_bytes(change.value).to_i32
        if @bytes > MAX_CHANGE_BYTES || @changes.size >= MAX_CHANGES
          raise LimitError.new("the call changes more than #{MAX_CHANGES} things or #{MAX_CHANGE_BYTES} bytes")
        end
        @changes << change
      end
    end
  end
end
