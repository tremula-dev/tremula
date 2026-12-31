require "random/secure"
require "awsm-component-runtime"
require "tremula/wire/codec"
require "./change"
require "./work"

module Tremula
  module Objects
    # A call of a class that is running, as its host functions see it. The slot is locked.
    class Invocation
      include Work

      # Where the result of a host function goes, a `result` whose first case is what they say it is.
      alias Result = Awsm::Component::DirectValue

      # What a method can't be told by an error, because the class would have to be ignoring its limits.
      class LimitError < Exception
      end

      # A call must not change more than this, because it has to fit into a frame for the replicas.
      MAX_CHANGE_BYTES = 4 * 1024 * 1024
      MAX_CHANGES      = 10_000

      # Gates have none.
      getter changes : Array(Change) { Array(Change).new }
      # What it costs to look at what was before.
      @going_back : Int32?

      getter now : Time
      # Whoever asked for it.
      getter caller : Wire::Request::Caller

      # Who may look at what, and change it.
      enum Access
        # A method, or something that expires.
        Change
        # A gate that decides about a change, which it can compare with what was before.
        Compare
        # A gate that decides whether something may happen.
        Read
      end

      # Whether the gate has accepted the object as it was before. Nil if that has never mattered to it.
      property accepted : Bool?
      # Whether it has asked for that.
      getter? wants_accepted = false

      def initialize(@shard : Shard, @object : Shard::Path, @now : Time, @caller : Wire::Request::Caller = Wire::Request::Caller::INTERNAL, @access : Access = Access::Change, @allowance : Int64 = Int64::MAX)
        @bytes = 0
      end

      # Runs the block with the data as it was before the change that has to be judged.
      def before(& : -> Nil) : Nil
        raise ClientError.new("BADREQUEST", "Only check-change has something from before") unless @access.compare?
        weight = @going_back ||= Work::UNDO * 2 * @shard.undo_weight
        pay(weight)
        @shard.as_before { yield }
      end

      def accepted_before? : Bool
        @wants_accepted = true
        @accepted == true
      end

      # Something to put values into on their way to the guest, which can be used again and again.
      setter buffer : IO::Memory = IO::Memory.new(0)

      def path_within(text : Bytes) : DottedPath?
        pay(text.size * Work::PATH)
        Objects.path_within(text)
      end

      def get(path : DottedPath?, result : Result) : Nil
        @shard.inspect_within(@object, path, @now) do |node|
          result.write_case(0)
          node ? Values.write(result.payload, node, @now, @buffer, self) : Values.write(result.payload, nil)
        end
      end

      def exists(path : DottedPath?, result : Result) : Nil
        @shard.inspect_within(@object, path, @now) { |node| result.write_case(0, !node.nil?) }
      end

      def children(path : DottedPath?, result : Result) : Nil
        @shard.inspect_within(@object, path, @now) do |node|
          result.write_case(0)
          next unless children = node.try(&.map?)
          names = result.payload
          pay(Work::NODE * children.size)
          count = 0
          bytes = 0_i64
          children.each do |key, child|
            next if child.expired?(@now)
            count += 1
            bytes += key.bytesize
          end
          pay(bytes // Work::BYTES)
          names.allocate(count)
          i = 0
          children.each do |key, child|
            next if child.expired?(@now)
            names[i].write(key)
            i += 1
          end
        end
      end

      def kind(path : DottedPath?, result : Result) : Nil
        @shard.inspect_within(@object, path, @now) { |node| result.write_case(0, node ? node.type_name : "none") }
      end

      def size(path : DottedPath?, result : Result) : Nil
        @shard.inspect_within(@object, path, @now) do |node|
          node.try(&.map?).try { |children| pay(Work::LOOK * children.size) }
          result.write_case(0, node ? node.size(@now).to_u64 : 0_u64)
        end
      end

      def ttl(path : DottedPath?, result : Result) : Nil
        there, expires_at = @shard.expiry_within(path ? @object + path.to_segments : @object, @now)
        ms = !there ? -2_i64 : expires_at ? milliseconds_until(expires_at) : -1_i64
        result.write_case(0, ms)
      end

      private def milliseconds_until(time : Time) : Int64
        (time - @now).total_milliseconds.ceil.to_i64
      end

      def details(path : DottedPath?, result : Result) : Nil
        found = Array({Array(String), Node}).new
        @shard.inspect_within(@object, path, @now) { |node| find_details(node, Array(String).new, found) if node }
        result.write_case(0)
        list = result.payload
        pay(Work::DETAIL * found.size)
        list.allocate(found.size)
        found.each_with_index do |(keys, node), i|
          detail = list[i]
          names = detail[0]
          names.allocate(keys.size)
          keys.each_with_index do |key, j|
            pay(key.bytesize // Work::BYTES)
            names[j].write(key)
          end
          detail[1].write(node.type_name)
          detail[2].write(node.expires_at.try { |time| milliseconds_until(time) } || -1_i64)
        end
      end

      private def find_details(node : Node, keys : Array(String), found : Array({Array(String), Node})) : Nil
        case content = node.value
        when MapData
          pay(Work::NODE * content.size)
          found << {keys.dup, node} if node.expires_at
          content.each { |key, child| find_details_in(child, key, keys, found) }
        when ListData
          pay(Work::NODE * content.size)
          found << {keys.dup, node} if node.expires_at
          content.each_with_index { |child, i| find_details_in(child, i.to_s, keys, found) }
        when SlabHandle, String, Bytes, Int64, Float64, Bool
          found << {keys.dup, node} if node.expires_at
        else
          found << {keys.dup, node}
        end
      end

      private def find_details_in(child : Node, key : String, keys : Array(String), found : Array({Array(String), Node})) : Nil
        return if child.expired?(@now)
        keys << key
        find_details(child, keys, found)
        keys.pop
      end

      # Yields for the value, which can be large, so that this comes last.
      def set(path : String, ttl_ms : Int64?, result : Result, & : -> Value) : Nil
        expires_at = expiry(ttl_ms)
        segments = resolve(path)
        @shard.check_within(segments, @now)
        value = yield
        raise ClientError.new("BADREQUEST", "null can't be stored") if value.nil?
        pay(Work::CHANGE + Work.of(value))
        @shard.put_within(segments, value, expires_at, @now)
        note(Change.new(:put, path, value, expires_at))
        result.write_case(0)
      end

      def add(path : String, delta : Int64, result : Result) : Nil
        pay(Work::CHANGE)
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
        pay(Work::CHANGE)
        there = @shard.remove_within(resolve(path), @now)
        note(Change.new(:remove, path)) if there
        result.write_case(0, there)
      end

      def expire(path : String, ttl_ms : Int64?, result : Result) : Nil
        pay(Work::CHANGE)
        expires_at = expiry(ttl_ms)
        there = @shard.expire_within(resolve(path), expires_at, @now)
        note(Change.new(:expire, path, nil, expires_at)) if there
        result.write_case(0, there)
      end

      def identity(result : Result) : Nil
        identity = @caller.identity
        return result.write_case(0) if identity.nil?
        pay(Work.of(identity))
        result.write_case(1)
        Values.write(result.payload, identity)
      end

      def random_id : String
        pay(Work::RANDOM)
        Random::Secure.hex(16)
      end

      # Has to be called before anything of what the guest wants to change is looked at.
      def check_writable : Nil
        raise ClientError.new("READ-ONLY", "Gates can't change anything") unless @access.change?
      end

      private def resolve(path : String) : Shard::Path
        path.empty? ? @object : @object + Objects.relative(path)
      end

      private def expiry(ttl_ms : Int64?) : Time?
        return unless ttl_ms
        raise ClientError.new("BADREQUEST", "ttl-ms must be between 1 and #{Shard::MAX_TTL_MS}") unless 1 <= ttl_ms <= Shard::MAX_TTL_MS
        # Not everything that has to be the same on all nodes can hold nanoseconds.
        Time.unix_ms(@now.to_unix_ms + ttl_ms)
      end

      private def note(change : Change) : Nil
        @bytes += 32 + change.path.bytesize + ValueHelpers.estimate_bytes(change.value).to_i32
        if @bytes > MAX_CHANGE_BYTES || changes.size >= MAX_CHANGES
          raise LimitError.new("the call changes more than #{MAX_CHANGES} things or #{MAX_CHANGE_BYTES} bytes")
        end
        changes << change
      end
    end
  end
end
