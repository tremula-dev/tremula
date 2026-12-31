require "../objects/object_class"
require "../shard_objects"

module Tremula
  module Cluster
    # Objects with behaviour. The primary runs their methods, with the slot locked, and records what came
    # of it, so that no other copy has to run them again.
    class Slot
      Log = ::Log.for(self)

      # A handler that has failed is tried again after this time, and then after twice as long each time.
      RETRY_AFTER     =    100_i64
      MAX_RETRY_AFTER = 30_000_i64

      # Which nodes have to be left to the class of their object when they expire. Part of the slot's
      # data: a primary that doesn't have the class must not remove them without it.
      private class Guard < Shard::Guard
        getter patterns : Array(Objects::Pattern)

        def initialize(@patterns : Array(Objects::Pattern) = Array(Objects::Pattern).new)
        end

        def object_size(segments : Shard::Path) : Int32?
          @patterns.each { |pattern| return pattern.size if segments.size > pattern.size && pattern.matches?(segments) }
        end

        def to_value : Value
          @patterns.map(&.text.as(Value))
        end
      end

      # What has expired of an object.
      private class Overdue
        getter paths = Deque(Shard::Path).new
        property failures = 0
        property retry_at = 0_i64
        property problem = ""
      end

      @guard = Guard.new
      # Only what the primary has found since it is that.
      @overdue = Hash(String, Overdue).new

      private def call(request : Wire::Request, now : Time, id : WriteId?, announce : Bool) : Commands::Response
        path = @dispatcher.engine.parse_path(request.path.not_nil!)
        method = path.last?.as?(Pathological::KeySegment).try(&.key)
        segments = path[0...-1]
        object_class = @classes.find(segments)
        check_class(segments) unless object_class
        raise ClientError.new("NOCLASS", "There is no class for #{Paths.join(segments)}") unless object_class && method
        raise ClientError.new("NOMETHOD", "The class of #{Paths.join(segments)} has no methods") unless object_class.methods?
        unless @dispatcher.engine.router.route(segments).slot == @id
          raise InvalidPathError.new("#{Paths.join(segments)} is above the ownership roots")
        end
        # Methods want to know who it is.
        check_known(request.caller)
        route = @dispatcher.engine.route(segments)

        object = Paths.join(segments)
        arguments = request.value.as?(Hash(String, Value)) || Hash(String, Value).new
        if gated_object?(segments)
          time = Math.max(now, @shard.clock)
          allowed = authorize_call(segments, path, request.caller, time)
        end
        result = record_call(segments, object, now, id, announce, route.owner_key, caller: request.caller, allowed: allowed) do |invocation|
          object_class.call(invocation, method, arguments)
        end
        return ClientError.new("REFUSED", "#{result.code}: #{result.message}") if result.is_a?(Objects::Refusal)
        # A call that has only read something is a reason to restart an idle expiry, too.
        @shard.exists?(segments, now) unless @shard.dirty?
        result
      rescue ex : ClientError
        ex
      end

      # Raises if there should be a class for an object, but this node doesn't have it.
      private def check_class(object : Shard::Path) : Nil
        plugin = @classes.missing.find { |missing| missing.behaves? && Objects::Pattern.new(missing.pattern).matches?(object) } || return
        raise ClientError.new("NOGATE", "Class #{plugin.name} of #{plugin.pattern} is missing on this node, so its methods can't be called")
      end

      # Runs something of a class and records it. The block returns the answer, or a refusal, which undoes
      # everything.
      private def record_call(segments : Shard::Path, object : String, now : Time, id : WriteId?, announce : Bool, owner_key : String?, expired : String? = nil, caller : Wire::Request::Caller = Wire::Request::Caller::INTERNAL, allowed : Hash(Objects::Gate, Set(Shard::Path))? = nil, & : Objects::Invocation -> Value | Objects::Refusal) : Value | Objects::Refusal
        version = @shard.version
        result : Value | Objects::Refusal = nil
        changes = Array(Objects::Change).new
        @shard.record(now) do |time|
          invocation = Objects::Invocation.new(@shard, segments, time, caller)
          @shard.transaction do
            gone = expired.try { |path| segments + Objects.relative(path) }
            gone.try { |leaving| @shard.revive_within(leaving) }
            result = yield invocation
            next false if result.is_a?(Objects::Refusal)
            gone.try { |leaving| @shard.remove_within(leaving, time) }
            judge_call(segments, invocation.changes, gone, caller, time, allowed) if gated_object?(segments)
            true
          end
          @shard.accessed(owner_key, time)
          changes = invocation.changes
        rescue ex : Objects::Failure
          Log.warn { "#{object}: #{ex.message}" }
          raise ClientError.new("FAILED", "The class of #{object} failed: #{ex.message}")
        end
        return result if result.is_a?(Objects::Refusal) || !@shard.dirty?
        note_accepted(@shard.clock) if gated_object?(segments)

        answer = result.as(Value)
        entry = [answer, changes.map(&.to_value.as(Value)), expired] of Value
        log_write(Wire::Request.new(Objects::APPLY, object, entry), version, id)
        @history.add(id, @log.last_seq, answer, @shard.clock) if id
        # Indexes are there with every copy, but only one announces what has changed.
        Objects.announce(@dispatcher.engine, announce ? @dispatcher.broker : nil, object, changes, expired, @shard.clock)
        answer
      end

      # --- Expiry ---

      # Has to be called before anything is written: lets everything have expired that is due by then.
      # Otherwise, a write could replace a node whose end the class of the object has to know about.
      #
      # Raises if that isn't possible for an object that `request` is about, unless it removes all of it.
      private def expire_before(request : Wire::Request, now : Time) : Nil
        return if @guard.patterns.empty? && @classes.expiring.empty?
        guard_objects
        now = Math.max(now, @shard.clock)
        find_overdue(now)
        return if @overdue.empty?
        Commands::Schema.each_path(request) { |path| expire_at(path, request.op, now) }
      end

      private def expire_at(path : String, op : String, now : Time) : Nil
        segments = @dispatcher.engine.parse_path(path)
        # The last part is the name of the method, which can change anything in its object.
        segments = segments[0...-1] if op == "call"
        @overdue.keys.each do |object|
          base = @dispatcher.engine.parse_path(object)
          # Removing the object, or everything above it, needs no class.
          next if op == "del" && segments.size <= base.size
          common = Math.min(segments.size, base.size)
          next unless segments[0, common] == base[0, common]
          expire_object(object, now, Int32::MAX)
          next unless overdue = @overdue[object]?
          raise ClientError.new("OVERDUE", "Something in #{object} has expired, which its class has to deal with first: #{overdue.problem}")
        end
      end

      # Makes sure that all copies know which nodes need a class before anything is swept, and which don't any more.
      private def guard_objects : Nil
        return if guarded?
        patterns = @classes.expiring
        version = @shard.version
        @shard.record(@shard.clock) { }
        log_write(Wire::Request.new(Objects::GUARD, value: patterns.map(&.text.as(Value))), version)
        self.guard = patterns
      end

      private def guard=(patterns : Array(Objects::Pattern)) : Nil
        @guard = guard = Guard.new(patterns)
        @shard.guard = patterns.empty? ? nil : guard
        # What waits for a class that is gone expires like everything else.
        @overdue.reject! do |_, overdue|
          next false if overdue.paths.any? { |path| guard.object_size(path) }
          overdue.paths.each { |path| @shard.remind(path) }
          true
        end
      end

      # From the log, or from a dump.
      private def load_guard(value : Value) : Nil
        self.guard = value.as(Array(Value)).map { |text| Objects::Pattern.new(text.as(String)) }
      end

      private def find_overdue(now : Time) : Nil
        return unless @shard.due?(now)
        @shard.take_due(now) do |segments|
          size = @guard.object_size(segments).not_nil!
          (@overdue[Paths.join(segments[0, size])] ||= Overdue.new).paths << segments
        end
      end

      # Lets up to `max` nodes expire that need a class. Returns whether anything has changed.
      private def expire_objects(now : Time, max : Int32) : Bool
        now = Math.max(now, @shard.clock)
        find_overdue(now)
        left = max
        @overdue.keys.each do |object|
          break if left <= 0
          left -= expire_object(object, now, left)
        end
        left < max
      end

      # Returns for how many nodes of the object something was recorded.
      private def expire_object(object : String, now : Time, max : Int32) : Int32
        overdue = @overdue[object]
        base = @dispatcher.engine.parse_path(object)
        object_class = @classes.find(base)
        done = 0
        while done < max && (segments = overdue.paths.first?)
          if @shard.still_due?(segments, now)
            return done if Cluster.clock < overdue.retry_at
            problem = object_class && object_class.expires? ? expire_node(object_class, object, base, segments, now) : "this node doesn't have the class"
            if problem
              fail_expiry(object, overdue, problem)
              return done
            end
            done += 1
            overdue.failures = 0
          end
          overdue.paths.shift
        end
        @overdue.delete(object) if overdue.paths.empty?
        done
      end

      # Returns why that wasn't possible.
      private def expire_node(object_class : Objects::ObjectClass, object : String, base : Shard::Path, segments : Shard::Path, now : Time) : String?
        path = Paths.join(segments[base.size..])
        result = record_call(base, object, now, nil, true, nil, expired: path) { |invocation| object_class.expired(invocation, path) }
        "#{result.code}: #{result.message}" if result.is_a?(Objects::Refusal)
      rescue ex : ClientError
        ex.detail
      end

      private def fail_expiry(object : String, overdue : Overdue, problem : String) : Nil
        Log.warn { "Can't let something in #{object} expire: #{problem}" } if overdue.problem != problem
        overdue.problem = problem
        overdue.retry_at = Cluster.clock + Math.min(MAX_RETRY_AFTER, RETRY_AFTER << Math.min(overdue.failures, 10))
        overdue.failures += 1
      end

      # How many objects have something that should have expired, but can't.
      def overdue_objects : Int32
        synchronize { @overdue.count { |_, overdue| overdue.failures > 0 } }
      end

      # Whether there is something expired that has to be looked at before the next write.
      private def expiry_first?(now : Time) : Bool
        return false if @guard.patterns.empty? && @classes.expiring.empty?
        !@overdue.empty? || @shard.due?(Math.max(now, @shard.clock)) || !guarded?
      end

      # Whether the copies know which objects have a class that has to know what expires.
      private def guarded? : Bool
        patterns, wanted = @guard.patterns, @classes.expiring
        patterns.size == wanted.size && wanted.all? { |pattern| patterns.includes?(pattern) }
      end

      # Whether the sweep has something to do that isn't in the shard's own list.
      def overdue? : Bool
        !@overdue.empty?
      end

      private def forget_objects : Nil
        self.guard = Array(Objects::Pattern).new
        @overdue.clear
        @accepted.clear
      end
    end
  end
end
