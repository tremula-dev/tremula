require "../objects/object_class"
require "../shard_objects"

module Tremula
  module Cluster
    # Gates: whether somebody may do something, and whether what comes of a write is valid.
    #
    # Every write that can have to do with an object of a gate is carried out as an attempt. The gates
    # see its result before it is recorded, and if one of them refuses, all of it is undone. So it doesn't
    # matter what kind of write it is, or how it gets at the object. Only the primary asks: what is
    # recorded has been accepted, and other copies repeat it as it is.
    class Slot
      # A place that a request reads or writes.
      private record Place, segments : Shard::Path, op : String, writes : Bool

      # How many objects a single request may have to do with, and how much all gates together may do for it, in
      # the units of `Objects::Work`. It holds up everybody else who uses the slot.
      MAX_OBJECTS =          10_000
      MAX_WORK    = 500_000_000_i64

      private class LimitError < ClientError
        def initialize(message : String)
          super("GATELIMIT", message)
        end
      end

      # What the gates may still do for a request.
      private class Effort
        getter left : Int64 = MAX_WORK

        # Raises if that was the last of it.
        def spend(work : Int64) : Nil
          @left -= work
          raise LimitError.new("The gates have too much to do for this. Split it up") if @left <= 0
        end

        # Has to be called before the block looks at what was there before, with what that costs.
        def go_back(shard : Shard) : Nil
          spend(Objects::Work::UNDO * 2_i64 * shard.undo_weight)
        end
      end

      # An object that the current attempt has changed: the paths in it, and its version before, or nil if it is new. That
      # is only known if the gate wants to know what it has accepted.
      private class Changed
        getter paths = Array(String).new
        property former : UInt64?

        def self.add(all : Hash(Shard::Path, Changed), object : Shard::Path, path : String) : Changed
          (all[object] ||= new).tap(&.paths.<<(path))
        end
      end

      # What is attached to objects, as far as this node knows. See `Node#classes`.
      getter classes : Objects::Classes = Objects::Classes::NONE

      # All that have to be asked, even if this node lacks them. Never changed in place, so that it can be read
      # without the lock.
      getter gates = Array(Objects::Gate).new
      # Whether any of them wants to know about reads.
      @watchful = false
      @gate_depth = 0

      # The version of objects that a gate has accepted, for gates that want to know. Only what this primary
      # has seen itself. The last ones that have changed are enough.
      MAX_ACCEPTED = 1_000
      @accepted = Hash({Objects::Gate, Shard::Path}, UInt64).new
      # What gates have just accepted, but isn't final yet.
      @accepting = Array({Objects::Gate, Shard::Path}).new
      # What the current write has to announce. Used again for the next.
      @events = Array(Proc(Nil)).new

      # Takes effect between two writes.
      def classes=(classes : Objects::Classes) : Objects::Classes
        synchronize do
          @classes = classes
          @gates = gates = classes.gates.dup
          @gate_depth = gates.max_of?(&.pattern.size) || 0
          @accepted.clear
          @watchful = gates.any?(&.authorizes?)
        end
        classes
      end

      # --- What a request is about ---

      # Whether a write has to be judged.
      private def gated?(request : Wire::Request) : Bool
        return false if @gates.empty? || request.caller.internal?
        return false unless concerned?(request) { |segments| @gates.any?(&.pattern.related?(segments)) }
        check_known(request.caller)
        true
      end

      # Whether the block returns true for a place that a request is about. Most have only one, which this
      # doesn't allocate anything for.
      private def concerned?(request : Wire::Request, & : Shard::Path -> Bool) : Bool
        if request.op.in?("batch", "merge", Objects::APPLY) || request.opts.try(&.has_key?("sources"))
          return places(request).any? { |place| yield place.segments }
        end
        yield request.resolved_segments || segments_of(request.path)
      end

      private def gated?(path : DottedPath | Pathological::EncodedPath) : Bool
        @gates.any?(&.pattern.related?(path))
      end

      # Another node has passed on a request without saying who it is from. It may not know yet that there are
      # gates, so it can try again.
      private def check_known(caller : Wire::Request::Caller) : Nil
        raise ClientError.new("TRYAGAIN", "A node hasn't said on whose behalf this is, so gates can't decide about it") if caller.unknown?
      end

      # Notes that the application itself reads something, which gates aren't asked about. Returns false if gates have
      # to do with it, and it isn't `known` that it is the application.
      def pass_by(path : DottedPath | Pathological::EncodedPath, known : Bool) : Bool
        return true unless @watchful
        @gates.each do |gate|
          next unless gate.authorizes? && gate.pattern.related?(path)
          return false unless known
          gate.unasked.add(@id)
        end
        true
      end

      # The same for all that a request is about.
      private def pass_by(gates : Array(Objects::Gate), places : Array(Place)) : Nil
        gates.each { |gate| gate.unasked.add(@id) if gate.authorizes? && places.any? { |place| gate.pattern.related?(place.segments) } }
      end

      def watchful? : Bool
        @watchful
      end

      private def places(request : Wire::Request) : Array(Place)
        result = Array(Place).new
        if request.op == "batch"
          request.opts.try(&.["guards"]?).as?(Array(Value)).try &.each do |guard|
            guard.as?(Hash(String, Value)).try { |fields| result << Place.new(segments_of(fields["path"]?.as?(String)), "get", false) }
          end
          Commands::Schema.batch_ops(request).each { |operation| add_places(operation, result) }
        else
          add_places(request, result)
        end
        result
      end

      private def add_places(request : Wire::Request, result : Array(Place)) : Nil
        if request.op == Objects::APPLY
          Objects.replaced_by(request) { |path| result << Place.new(segments_of(path), "call", true) }
          return
        end
        segments = request.resolved_segments || segments_of(request.path)
        value = request.value
        if request.op == "merge" && value.is_a?(Hash(String, Value)) && request.opts.try { |opts| opts["ttl_ms"]? || opts["expires_at"]? }.nil?
          add_merged(segments, value, result)
        else
          result << Place.new(segments, request.op, Commands::Schema::WRITES.includes?(request.op))
        end
        request.opts.try(&.["sources"]?).as?(Array(Value)).try &.each do |source|
          result << Place.new(segments_of(source.as?(String)), "get", false)
        end
      end

      # A merge leaves everything alone that its value doesn't have.
      private def add_merged(segments : Shard::Path, value : Value, result : Array(Place)) : Nil
        unless value.is_a?(Hash(String, Value)) && segments.size < @gate_depth && @gates.any?(&.pattern.related?(segments))
          result << Place.new(segments, "merge", true)
          return
        end
        value.each { |key, item| add_merged(segments + [Pathological::KeySegment.new(key).as(Pathological::PathSegment)], item, result) }
      end

      private def segments_of(path : String?) : Shard::Path
        path ? @dispatcher.engine.parse_path(path) : Shard::Path.new
      end

      # The part of a path that is within an object, as far as gates can look it up. What comes after that is
      # part of what this leads to.
      private def within(segments : Shard::Path, size : Int32) : String
        # A filter depends on more than what it finds.
        return "" if segments.any? { |segment| !segment.is_a?(Pathological::KeySegment | Pathological::IndexSegment | Pathological::WildcardSegment | Pathological::SliceSegment) }
        String.build do |io|
          segments.each(within: size..) do |segment|
            break unless segment.is_a?(Pathological::KeySegment) && plain?(segment.key)
            io << '.' unless io.empty?
            io << segment.key
          end
        end
      end

      private def plain?(key : String) : Bool
        !key.empty? && key.each_byte.all? { |byte| Paths.key_byte?(byte) }
      end

      # The path as text, or what is above it if that can't name it.
      private def name_of(place : Place) : String
        segments = place.segments.take_while { |segment| segment.is_a?(Pathological::KeySegment) && plain?(segment.key) }
        segments.empty? ? "." : Paths.join(segments)
      end

      # --- Writes ---

      private def apply_gated(request : Wire::Request, now : Time, id : WriteId?, announce : Bool) : Commands::Response
        if segments = within_object?(request)
          return apply_within_object(request, segments, now, id, announce)
        end
        gates, places = @gates, places(request)
        version = @shard.version
        events = Array(Proc(Nil)).new
        response : Commands::Response = nil
        @shard.record(now) do |time|
          effort = Effort.new
          @shard.attempt do
            allowed = authorize(gates, places, request.caller, time, effort)
            response = @dispatcher.execute(request, replaying: !announce, now: time, events: events)
            next false if response.is_a?(ClientError)
            judge(gates, places, operation(request), request.caller, time, effort, allowed) if @shard.dirty?
            true
          end
        rescue ex : ClientError
          response = ex
        end
        if response.is_a?(ClientError)
          # They may know already about what was undone.
          places.each { |place| @dispatcher.engine.maintain_indexes_for(name_of(place), now) if place.writes } unless @dispatcher.engine.indexes.empty?
          return response
        end
        record_gated(request, response, version, id, now)
        announce_gated(places, events)
        response
      end

      private def record_gated(request : Wire::Request, response : Commands::Response, version : UInt64, id : WriteId?, now : Time) : Nil
        return unless @shard.dirty?
        note_accepted(now)
        log_write(request, version, id)
        @history.add(id, @log.last_seq, response.as(Value), @shard.clock) if id
      end

      # The path of a write if all gates that it is about see it as a single one, to an object or to something in it.
      # Nearly all writes are like that, so they get a way that takes less.
      private def within_object?(request : Wire::Request) : Shard::Path?
        return if request.op.in?("batch", "merge", Objects::APPLY) || !Commands::Schema::WRITES.includes?(request.op) || request.opts.try(&.has_key?("sources"))
        segments = request.resolved_segments || segments_of(request.path)
        return unless segments.all?(Pathological::KeySegment)
        segments unless @gates.any? { |gate| segments.size < gate.pattern.size && gate.pattern.related?(segments) }
      end

      # The same as `apply_gated` for such a write. Garbage is what costs most here, because all threads wait while it is
      # collected.
      private def apply_within_object(request : Wire::Request, segments : Shard::Path, now : Time, id : WriteId?, announce : Bool) : Commands::Response
        gates, caller, place = @gates, request.caller, Place.new(segments, request.op, true)
        version = @shard.version
        events = @events.clear
        response : Commands::Response = nil
        # Gates for the same objects share these.
        object, path = segments, ""
        @accepting.clear
        @shard.record(now) do |time|
          effort = Effort.new
          @shard.attempt do
            if @watchful && (caller.user? || caller.application?)
              gates.each do |gate|
                next unless gate.authorizes? && gate.pattern.matches?(segments)
                next gate.unasked.add(@id) unless caller.user?
                object, path = part_of(segments, gate.pattern.size, object, path)
                admit(gate, object, place, path, caller, time, effort)
              end
            end
            response = @dispatcher.execute(request, replaying: !announce, now: time, events: events)
            next false if response.is_a?(ClientError)
            # Reading a node restarts its idle expiry, too.
            next true if !@shard.dirty? || request.op == "touch"
            gates.each do |gate|
              next unless gate.checks? && gate.pattern.matches?(segments)
              object, path = part_of(segments, gate.pattern.size, object, path)
              changed = changed_object(gate, object, path, time, effort) || next
              judge_object(gate, object, request.op, changed, caller, time, effort)
            end
            true
          end
        rescue ex : ClientError
          response = ex
        end
        if response.is_a?(ClientError)
          @dispatcher.engine.maintain_indexes_for(name_of(place), now) unless @dispatcher.engine.indexes.empty?
          return response
        end
        record_gated(request, response, version, id, now)
        announce_gated([place], events) unless events.empty?
        response
      end

      # The object that the first `size` segments lead to, and the path from there. `object` and `path` are
      # those of another gate, or all of the segments.
      private def part_of(segments : Shard::Path, size : Int32, object : Shard::Path, path : String) : {Shard::Path, String}
        return {segments, ""} if size == segments.size
        return {object, path} if size == object.size
        last = segments.last.as(Pathological::KeySegment).key
        {segments[0, size], size + 1 == segments.size && plain?(last) ? last : within(segments, size)}
      end

      # The same as `changed_objects` for a single one.
      private def changed_object(gate : Objects::Gate, object : Shard::Path, path : String, now : Time, effort : Effort) : Changed?
        version = @shard.version_within(object, now)
        return if version && version <= @shard.version_before
        if version.nil? || gate.remembers?
          effort.go_back(@shard)
          former = @shard.as_before { @shard.version_within(object, now) }
          return if version.nil? && former.nil?
        end
        changed = Changed.new
        changed.paths << path
        changed.former = former
        changed
      end

      private def announce_gated(places : Array(Place), events : Array(Proc(Nil))) : Nil
        return if events.empty?
        if odd = places.find { |place| place.writes && place.segments.any? { |segment| segment.is_a?(Pathological::KeySegment) && !plain?(segment.key) } }
          # As text, its path could be that of something else, which other clients may see.
          @dispatcher.broker.publish_mutation(name_of(odd), odd.op)
        else
          events.each(&.call)
        end
      end

      private def operation(request : Wire::Request) : String
        return request.op unless request.op == Objects::APPLY
        Objects.expiry?(request) ? "expired" : "call"
      end

      # Raises unless the caller may do all of this. Returns the objects that each gate was asked about.
      #
      # Only users are asked about. The application itself may do everything, and what is made up for was allowed
      # when it was first done.
      private def authorize(gates : Array(Objects::Gate), places : Array(Place), caller : Wire::Request::Caller, now : Time, effort : Effort) : Hash(Objects::Gate, Set(Shard::Path))?
        return unless @watchful
        check_known(caller)
        pass_by(gates, places) if caller.application?
        return unless caller.user?
        gates.each_with_object(Hash(Objects::Gate, Set(Shard::Path)).new) do |gate, allowed|
          next unless gate.authorizes?
          asked = allowed[gate] = Set(Shard::Path).new
          places.each do |place|
            if gate.pattern.matches?(place.segments)
              object = place.segments[0, gate.pattern.size]
              asked << object
              admit(gate, object, place, within(place.segments, gate.pattern.size), caller, now, effort)
            elsif gate.pattern.related?(place.segments)
              path = place.segments.size > gate.pattern.size ? within(place.segments, gate.pattern.size) : ""
              found = within_limits(gate) { objects_of(gate, place.segments, now, effort) } || next
              found.each do |object, _|
                asked << object
                admit(gate, object, place, path, caller, now, effort, direct: false)
              end
            end
          end
        end
      end

      # The same for a call of a method, which is up to the gates of the object that has it, and of those that this is in.
      # Objects within it have nothing to do with that: what the method changes there is judged when it is done.
      private def authorize_call(object : Shard::Path, path : Shard::Path, caller : Wire::Request::Caller, now : Time) : Hash(Objects::Gate, Set(Shard::Path))?
        return unless @watchful
        place, effort = Place.new(path, "call", true), Effort.new
        pass_by(@gates, [Place.new(object, "call", true)]) if caller.application?
        return unless caller.user?
        @gates.each_with_object(Hash(Objects::Gate, Set(Shard::Path)).new) do |gate, allowed|
          next unless gate.authorizes?
          asked = allowed[gate] = Set(Shard::Path).new
          next unless gate.pattern.matches?(object)
          outer = object[0, gate.pattern.size]
          asked << outer
          admit(gate, outer, place, within(path, gate.pattern.size), caller, now, effort)
        end
      end

      # The objects of a gate at or below a path, with their versions.
      private def objects_of(gate : Objects::Gate, within : Shard::Path, now : Time, effort : Effort) : Array({Shard::Path, UInt64})
        found = Array({Shard::Path, UInt64}).new
        looks = @shard.each_object(gate.pattern.keys, within, now, max: effort.left // LOOK) do |object, version|
          raise LimitError.new("There are more than #{MAX_OBJECTS} objects here that gates have to look at. Split it up") if found.size >= MAX_OBJECTS
          found << {object, version}
        end
        effort.spend(looks * LOOK)
        found
      end

      # What it costs to look at a node on the way to objects.
      LOOK = 100_i64

      # Returns nil if the block finds that there is too much to do for a gate that only reports.
      private def within_limits(gate : Objects::Gate, enforce : Bool = true, & : -> T) : T? forall T
        yield
      rescue ex : LimitError
        gate.failed.add(1_i64)
        gate.log(ex.detail)
        raise ex if enforce && !gate.report?
      end

      # Raises unless the caller may do something with an object. If it is only one of many, they aren't told which.
      private def admit(gate : Objects::Gate, object : Shard::Path, place : Place, path : String, caller : Wire::Request::Caller, now : Time, effort : Effort, direct : Bool = true) : Nil
        access = Objects::AccessTo.new(gate.pattern.name_of(object), place.op, place.writes, path)
        ask(gate, object, "DENIED", caller, now, effort, Objects::Invocation::Access::Read, named: direct) { |invocation| gate.authorize(invocation, access) }
      end

      # Raises if a gate refuses what the current attempt has changed. Without `enforce`, that is only
      # counted.
      private def judge(gates : Array(Objects::Gate), places : Array(Place), operation : String, caller : Wire::Request::Caller, now : Time, effort : Effort, allowed : Hash(Objects::Gate, Set(Shard::Path))? = nil, enforce : Bool = true) : Nil
        @accepting.clear
        gates.each do |gate|
          asked = allowed.try(&.[gate]?)
          next unless gate.checks? || asked
          changed = within_limits(gate, enforce) { changed_objects(gate, places, now, effort) }
          next if changed.nil? || changed.empty?
          if asked
            # Those that are new, for example.
            fresh = changed.keys.reject { |object| asked.includes?(object) }
            effort.go_back(@shard) unless fresh.empty?
            @shard.as_before do
              fresh.each { |object| admit(gate, object, Place.new(object, operation, true), "", caller, now, effort, direct: false) }
            end unless fresh.empty?
          end
          next unless gate.checks?
          changed.each { |object, change| judge_object(gate, object, operation, change, caller, now, effort, enforce) }
        end
      end

      # Raises if a gate refuses what the current attempt has made of an object.
      private def judge_object(gate : Objects::Gate, object : Shard::Path, operation : String, changed : Changed, caller : Wire::Request::Caller, now : Time, effort : Effort, enforce : Bool = true) : Nil
        raise ClientError.new("GATEFAILED", above_roots(object)) if above_roots?(object)
        change = Objects::ChangeOf.new(gate.pattern.name_of(object), operation, changed.paths.uniq!)
        fine = ask(gate, object, "REFUSED", caller, now, effort, Objects::Invocation::Access::Compare, enforce: enforce) do |invocation|
          invocation.accepted = accepted?(gate, object, changed.former, now) if gate.remembers?
          gate.check(invocation, change).tap { gate.remembers = true if invocation.wants_accepted? }
        end
        @accepting << {gate, object} if fine && gate.remembers?
      end

      # Whether a gate has accepted an object as it was before the current attempt, when it had the version `former`.
      private def accepted?(gate : Objects::Gate, object : Shard::Path, former : UInt64?, now : Time) : Bool
        # Something in it may be over. That changes no version.
        return false if former.nil? || @shard.sweep_due?(now)
        if @shard.hides_something?(now)
          @accepted.clear
          return false
        end
        @accepted[{gate, object}]? == former
      end

      # What gates have accepted is final now.
      private def note_accepted(now : Time) : Nil
        @accepting.each do |key|
          @accepted.delete(key)
          version = @shard.version_within(key[1], now) || next
          @accepted.shift if @accepted.size >= MAX_ACCEPTED
          @accepted[key] = version
        end
        @accepting.clear
      end

      # Something has been removed because its time was over, without asking gates.
      private def forget_accepted(removed : Shard::Path) : Nil
        return if @accepted.empty?
        @gates.each do |gate|
          size = gate.pattern.size
          if gate.pattern.matches?(removed)
            @accepted.delete({gate, removed[0, size]})
          elsif gate.pattern.related?(removed)
            @accepted.clear
          end
        end
      end

      # The objects of a gate that the current attempt has changed, and where.
      #
      # Going back to what was there before takes as long as all that the attempt has done, so that happens
      # only once.
      private def changed_objects(gate : Objects::Gate, places : Array(Place), now : Time, effort : Effort) : Hash(Shard::Path, Changed)
        result = Hash(Shard::Path, Changed).new
        pattern = gate.pattern
        before = @shard.version_before
        # Those that aren't there now, and what is above objects, with those that are.
        absent = Array({Shard::Path, String}).new
        above = Hash(Shard::Path, { {Bool, Time?}, Array({Shard::Path, UInt64}) }).new
        places.each do |place|
          # Reading a node restarts its idle expiry, too.
          next if !place.writes || place.op == "touch"
          if pattern.matches?(place.segments)
            effort.spend(LOOK)
            object, path = place.segments[0, pattern.size], within(place.segments, pattern.size)
            if version = @shard.version_within(object, now)
              Changed.add(result, object, path) if version > before
            else
              absent << {object, path}
            end
          elsif place.segments.size < pattern.size && pattern.related?(place.segments)
            above[place.segments] ||= {@shard.expiry_within(place.segments, now), objects_of(gate, place.segments, now, effort)}
          end
        end
        return result if absent.empty? && above.empty? && (result.empty? || !gate.remembers?)
        effort.go_back(@shard)
        @shard.as_before do
          absent.each { |object, path| Changed.add(result, object, path) if @shard.version_within(object, now) }
          above.each do |segments, (expiry, found)|
            all = expiry != @shard.expiry_within(segments, now)
            there = found.to_set(&.[0])
            found.each { |object, version| Changed.add(result, object, "") if all || version > before }
            objects_of(gate, segments, now, effort).each { |object, _| Changed.add(result, object, "") unless there.includes?(object) }
          end
          result.each { |object, changed| changed.former = @shard.version_within(object, now) } if gate.remembers?
        end
        result
      end

      # Asks a gate something. Raises if the answer is no, or can't be had. Returns false if that would be so,
      # but doesn't matter.
      private def ask(gate : Objects::Gate, object : Shard::Path, code : String, caller : Wire::Request::Caller, now : Time, effort : Effort, access : Objects::Invocation::Access, named : Bool = true, enforce : Bool = true, & : Objects::Invocation -> Objects::Refusal?) : Bool
        problem = begin
          effort.spend(gate.overhead)
          gate.asked.add(1_i64)
          invocation = Objects::Invocation.new(@shard, object, now, caller, access, effort.left)
          refusal = begin
            yield invocation
          ensure
            # If it wasn't allowed more, this is why it has failed.
            effort.spend(invocation.work)
          end
          return true unless refusal
          gate.refused.add(1_i64)
          # Who can't see all of something isn't told what it is.
          detail = named ? "#{refusal.code}: #{refusal.message} (gate #{gate.name} of #{Paths.join(object)})" : "not-all: not everything here is for you (gate #{gate.name})"
          ClientError.new(code, detail)
        rescue ex : LimitError
          gate.failed.add(1_i64)
          ex
        rescue Objects::Gate::MissingError
          gate.failed.add(1_i64)
          ClientError.new("NOGATE", "Gate #{gate.name} of #{gate.pattern.text} is missing on this node, so this can't be checked")
        rescue ex : Objects::Failure | ClientError
          gate.failed.add(1_i64)
          ClientError.new("GATEFAILED", "Gate #{gate.name} of #{gate.pattern.text} failed: #{ex.message}")
        end
        report = gate.report? || !enforce
        gate.log("#{"would refuse, " if report}#{Paths.join(object)}#{" for #{caller.token}" if caller.token}: #{problem.message}") if report || !problem.code.in?("REFUSED", "DENIED")
        raise problem unless report
        false
      end

      # Whether methods and expiries of an object have to be judged.
      private def gated_object?(object : Shard::Path) : Bool
        !@gates.empty? && @gates.any?(&.pattern.related?(object))
      end

      # What a method has changed, with the change still being an attempt.
      private def judge_call(object : Shard::Path, changes : Array(Objects::Change), expired : Shard::Path?, caller : Wire::Request::Caller, now : Time, allowed : Hash(Objects::Gate, Set(Shard::Path))?) : Nil
        @accepting.clear
        places = changes.map { |change| Place.new(object + Objects.relative(change.path), "call", true) }
        places << Place.new(expired, "expired", true) if expired
        return if places.empty?
        # Nothing can keep things from expiring.
        judge(@gates, places, expired ? "expired" : "call", caller, now, Effort.new, allowed, enforce: expired.nil?)
      end

      # --- Reads ---

      # Raises unless the caller may read all that a request is about.
      private def authorize_read(request : Wire::Request, now : Time) : Nil
        return if !@watchful || request.caller.internal?
        return unless concerned?(request) { |segments| @gates.any? { |gate| gate.authorizes? && gate.pattern.related?(segments) } }
        now = Math.max(now, @shard.clock)
        authorize(@gates, places(request), request.caller, now, Effort.new)
      end

      # Runs the part of a read that is about this slot. `dispatcher` only knows this slot.
      def read_part(dispatcher : Commands::Dispatcher, request : Wire::Request, now : Time) : Commands::Response
        synchronize do
          if request.op == "index.query"
            pass_by(@gates, places(request)) if @watchful && request.caller.application?
            next pick(dispatcher.execute(request, now: now), request, now)
          end
          authorize_read(request, now)
          dispatcher.execute(request, now: now)
        rescue ex : ClientError
          ex
        end
      end

      # Leaves out what the caller may not read of what an index has found.
      private def pick(found : Commands::Response, request : Wire::Request, now : Time) : Commands::Response
        effort = Effort.new
        case found
        when Array(Value)        then found.select { |path| visible?(path.as(String), "index.query", request.caller, now, effort) }
        when Hash(String, Value) then found.select { |path, _| visible?(path, "index.query", request.caller, now, effort) }
        else                          found
        end
      end

      # Raises if that can't be found out.
      private def visible?(path : String, op : String, caller : Wire::Request::Caller, now : Time, effort : Effort) : Bool
        # The application itself was noted once for all that is found.
        return true unless caller.user? || caller.unknown?
        authorize(@gates, [Place.new(segments_of(path), op, false)], caller, Math.max(now, @shard.clock), effort)
        true
      rescue ex : ClientError
        raise ex unless ex.code == "DENIED"
        false
      end

      # --- Those who follow changes ---
      #
      # They hear of a change some time after it was made. What they get is decided by what is there then, so it
      # must not be more than what they could read at the same moment.

      # The part of an event at `path` that a user who watches `watched` may see, or nil.
      def visible_change(watched : String, path : String, event : Hash(String, Value), caller : Wire::Request::Caller, now : Time) : Hash(String, Value)?
        decide_event(caller) do
          effort = Effort.new
          if visible?(path, "watch", caller, now, effort)
            next event unless event.has_key?("value")
            now = Math.max(now, @shard.clock)
            there = @shard.inspect_within(segments_of(path), now) { |node| node && there?(node, event["value"], event["op"]?, now) }
            there ? event : event.reject("value")
          elsif watched.starts_with?("#{path}.") && visible?(watched, "watch", caller, now, effort)
            # It has replaced what they watch, along with other things.
            event.reject("value")
          end
        end
      end

      # Whether a user who follows a stream may see an entry. If not, `Ended` tells why.
      def visible_entry?(path : String, id : Data::StreamId, payload : Value, caller : Wire::Request::Caller, now : Time) : Nil
        decide_event(caller) do
          authorize(@gates, [Place.new(segments_of(path), "stream.follow", false)], caller, Math.max(now, @shard.clock), Effort.new)
          stream = @shard.inspect_within(segments_of(path), Math.max(now, @shard.clock)) { |node| node.try(&.value.as?(Data::StreamData)) }
          raise Ended.new("del") unless stream
          entry = stream.range(id, id, 1).first?
          # It is gone, so there would be a gap.
          raise Ended.new("lagged") unless entry && entry.payload == payload
        end
      end

      # Raises unless somebody may follow a stream, and returns what is there already.
      def follow_stream(path : String, after : Data::StreamId?, caller : Wire::Request::Caller, now : Time) : Array(Data::StreamEntry)
        synchronize do
          admit_follower(path, "stream.follow", caller, now)
          after ? @dispatcher.engine.stream_after(path, after) : Array(Data::StreamEntry).new
        end
      end

      # Somebody can't follow something any more.
      class Ended < Exception
        getter reason : String

        def initialize(@reason : String)
          super("This has ended: #{@reason}")
        end
      end

      private def decide_event(caller : Wire::Request::Caller, & : -> T) : T forall T
        synchronize do
          # Another node knows more than this one by now.
          raise Ended.new("moved") unless @role.primary?
          raise Ended.new("node_lost") unless writable?
          # The node that this is for didn't have to say who follows when it began. Now it has to.
          raise Ended.new("node_lost") if caller.unknown?
          yield
        end
      rescue ex : ClientError
        raise Ended.new(ex.code == "DENIED" ? "refused" : "failed")
      end

      # Whether a node still has what an event says about it.
      private def there?(node : Tremula::Node, value : Value, op : Value, now : Time) : Bool
        case content = node.value
        when Data::StreamData
          id = value.as?(Hash(String, Value)).try(&.["id"]?).as?(String)
          return content.range(Data::StreamId.parse(id), Data::StreamId.parse(id), 1).first?.try(&.to_value) == value if op == "stream.add" && id
        when Data::TimeSeriesData
          ms = value.as?(Array(Value)).try(&.first?).as?(Int64)
          return content.range(ms, ms).any? { |sample| sample.to_value == value } if op == "ts.add" && ms
        when MapData
          return merged?(node, value, now) if op == "merge"
        end
        node.to_value(now) == value
      end

      private def merged?(node : Tremula::Node?, value : Value, now : Time) : Bool
        node = nil if node.try(&.expired?(now))
        # A merge leaves that alone, so it says nothing about what is there.
        return true if value.nil?
        return false unless node
        return node.to_value(now) == value unless value.is_a?(Hash(String, Value)) && (children = node.map?)
        value.all? { |key, item| merged?(children[key]?, item, now) }
      end

      # Raises unless somebody may start to follow changes at `path`. Above objects, that depends on each
      # change.
      def admit_follower(path : String, op : String, caller : Wire::Request::Caller, now : Time) : Nil
        return unless @watchful
        segments = segments_of(path)
        return pass_by(@gates, [Place.new(segments, op, false)]) if caller.application?
        gates = @gates.select(&.pattern.matches?(segments))
        synchronize { authorize(gates, [Place.new(segments, op, false)], caller, Math.max(now, @shard.clock), Effort.new) } unless gates.empty?
      end

      # --- What is there already ---

      # Whether other slots have parts of the object, too.
      private def above_roots?(object : Shard::Path) : Bool
        @dispatcher.engine.router.route(object, need_owner_key: false).slot != @id
      end

      private def above_roots(object : Shard::Path) : String
        "#{Paths.join(object)} is above the ownership roots, so no gate can see all of it"
      end

      # What came of checking objects. `last` is where to go on, if there are more. `version` was that of the slot in
      # `term` before.
      record Inspection, checked : Int64, refused : Int64, failed : Int64, problems : Array(Value), last : String?, term : Int64, version : UInt64

      # Asks all gates about up to `max` objects below `path`, after the one that is called `after`. Up to `examples` problems are
      # described. The lock is only held for one object at a time. This ends sooner after `CHECK_WORK` or `CHECK_TIME`.
      #
      # `gates` don't have to be attached yet. With `since`, only what has changed after that version is checked, if this
      # is still the same `term`.
      def inspect_objects(path : String, after : String?, max : Int32, examples : Int32, now : Time, gates : Array(Objects::Gate) = @gates, since : {Int64, UInt64}? = nil) : Inspection
        within = segments_of(path)
        term, version = 0_i64, 0_u64
        gates = gates.select { |gate| gate.checks? && gate.pattern.related?(within) }
        found = Hash(String, {Shard::Path, Array(Objects::Gate)}).new
        synchronize do
          term, version = @term, @shard.version
          # The primary of another term may lack something that was never confirmed, and use its versions again.
          from = since && since[0] == term ? since[1] : 0_u64
          gates.group_by(&.pattern).each do |pattern, group|
            @shard.each_object(pattern.keys, within, now) do |object, changed|
              next if changed <= from && from > 0
              (found[Paths.join(object)] ||= {object, Array(Objects::Gate).new})[1].concat(group)
            end
          end
        end
        names = found.keys.sort!
        names = names.skip(names.bsearch_index { |name| name > after } || names.size) if after
        checked = refused = failed = 0_i64
        problems = Array(Value).new
        work, done, started = 0_i64, 0, Time.instant
        yielded = started
        names.each do |name|
          # There is always at least one, or else this would look like the end.
          break if done > 0 && (done >= max || work >= CHECK_WORK || started.elapsed >= CHECK_TIME)
          done += 1
          object, group = found[name]
          synchronize do
            next unless @shard.version_within(object, now)
            checked += 1
            # Together, they can't do more than for a write.
            effort = Effort.new
            group.each do |gate|
              problem = inspect_object(gate, object, now, effort) || next
              problem.code == "REFUSED" ? (refused += 1) : (failed += 1)
              problems << Hash(String, Value){"path" => name, "gate" => gate.name, "code" => problem.code, "problem" => problem.detail} if problems.size < examples
            end
            work += MAX_WORK - effort.left
          end
          # Other nodes have to hear from this one in the meantime.
          if yielded.elapsed >= CHECK_YIELD
            Fiber.yield
            yielded = Time.instant
          end
        end
        Inspection.new(checked, refused, failed, problems, names.size > done ? names[done - 1] : nil, term, version)
      end

      # After that, the next part has to be asked for. Whoever waits for this one might take the node for dead otherwise.
      CHECK_WORK = 100_000_000_i64
      CHECK_TIME = 500.milliseconds
      # How long this may keep others from using its thread, if one object doesn't take longer.
      CHECK_YIELD = 2.milliseconds

      private def inspect_object(gate : Objects::Gate, object : Shard::Path, now : Time, effort : Effort) : ClientError?
        return ClientError.new("GATEFAILED", above_roots(object)) if above_roots?(object)
        problem : ClientError? = nil
        @shard.attempt do
          effort.spend(gate.overhead)
          invocation = Objects::Invocation.new(@shard, object, now, access: :compare, allowance: effort.left)
          refusal = begin
            gate.check(invocation, Objects::ChangeOf.new(gate.pattern.name_of(object), "inspect", [""]))
          ensure
            effort.spend(invocation.work)
          end
          problem = ClientError.new("REFUSED", "#{refusal.code}: #{refusal.message}") if refusal
          false
        rescue ex : Objects::Gate::MissingError
          problem = ClientError.new("NOGATE", ex.message || "")
          false
        rescue ex : LimitError
          problem = ex
          false
        rescue ex : Objects::Failure | ClientError
          problem = ClientError.new("GATEFAILED", ex.message || "")
          false
        end
        problem
      end
    end
  end
end
