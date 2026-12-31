require "./shard"
require "./shard_undo"
require "./shard_before"

module Tremula
  # What objects with behaviour need of a shard (see `Objects`): several changes that can be undone
  # at little cost, and expiries that aren't carried out by the sweep.
  class Shard
    # Which nodes only the class of an object may remove once they have expired.
    abstract class Guard
      # The number of segments that lead to the object, or nil if the sweep can take the node.
      abstract def object_size(segments : Path) : Int32?
    end

    @guard : Guard?
    # Reminders of the nodes that `@guard` is about. They aren't in `@heap`, so that neither the sweep
    # nor eviction finds them.
    @guarded = ExpiryHeap.new
    @guarded_check = 64

    # Runs changes that take effect together, as a single write. They are undone if the block returns
    # false or raises. Has to be called within `record`. Returns whether anything has changed.
    #
    # The block may only use the methods below to change anything.
    def transaction(& : -> Bool) : Bool
      attempt do
        undo = @undo.not_nil!
        undo.version = @version + 1
        undo.changed = false
        next false unless yield && undo.changed?
        @version = undo.version
        @dirty = true
        true
      end
    end

    # --- Within a transaction ---

    # Raises if `put_within` would, whatever the value is.
    def check_within(segments : Path, now : Time) : Nil
      node = @root
      segments.each do |segment|
        raise wrong_type(node, "a map") unless node.map?
        node = stored_child(node, segment) || return
        return if node.expired?(now)
      end
    end

    # Creates or replaces something, and the maps that lead there.
    def put_within(segments : Path, value : Value, expires_at : Time?, now : Time) : Nil
      Members.check_sets(value)
      undo = @undo.not_nil!
      @trail.pop if approach(undo, segments, now)
      check_creatable!(segments)
      target = node = Node.from_value(value, @slab, undo.version, expires_at: expires_at)
      level = @trail.size - 1
      (segments.size - 1).downto(level + 1) do |i|
        map = MapData.new(initial_capacity: 1)
        map[key_of(segments[i])] = node
        node = Node.new(map, version: undo.version)
      end
      put_child(@trail.last, @trail.last.map?.not_nil!, key_of(segments[level]), node)
      mark(undo)
      undo.reminders << {target, segments} if expires_at
    end

    # Sets a number. If there is one already, it keeps its expiry.
    def assign_within(segments : Path, number : Int64, now : Time) : Nil
      undo = @undo.not_nil!
      return put_within(segments, number, nil, now) unless approach(undo, segments, now)
      node = @trail.last
      raise wrong_type(node, "an integer") unless node.value.is_a?(Int64)
      add_step(undo, Undo::ContentStep.new(node, owned: true))
      node.value = number
      mark(undo)
    end

    # Returns whether there was something.
    def remove_within(segments : Path, now : Time) : Bool
      undo = @undo.not_nil!
      return false unless approach(undo, segments, now)
      @trail.pop
      unlink(@trail.last, key_of(segments.last))
      mark(undo)
      true
    end

    # Changes when something expires, or whether it does. Returns whether it is there.
    def expire_within(segments : Path, expires_at : Time?, now : Time) : Bool
      undo = @undo.not_nil!
      return false unless approach(undo, segments, now)
      node = @trail.last
      return true if expires_at.nil? && node.expires_at.nil?
      node.expires_at = expires_at
      node.idle_ttl_ms = nil
      mark(undo)
      undo.reminders << {node, segments} if expires_at
      true
    end

    # Lets something be there that has expired, but hasn't been removed yet.
    def revive_within(segments : Path) : Nil
      undo = @undo.not_nil!
      node = stored_node(segments) || return
      undo.mark(segments)
      preserve(undo, node)
      node.expires_at = nil
      node.idle_ttl_ms = nil
    end

    # Yields what is there, if it hasn't expired. This is no reason to restart an idle expiry.
    def inspect_within(segments : Path, now : Time, & : Node? -> T) : T forall T
      yield live_node(segments, now)
    end

    # The same for something in an object, or for the object if there is no path. Classes and gates ask for a lot, so
    # this makes no garbage.
    def inspect_within(object : Path, path : DottedPath?, now : Time, & : Node? -> T) : T forall T
      node = object_node(object, now)
      path.try do |keys|
        keys.size.times do |i|
          node = node.try(&.map?).try(&.get_bytes?(keys.segment_bytes(i)))
          node = nil if node.try(&.expired?(now))
        end
      end
      yield node
    end

    # Whether something is there, and when it expires, by itself or with what it is in.
    def expiry_within(segments : Path, now : Time) : {Bool, Time?}
      node = @root
      expiry : Time? = nil
      segments.each do |segment|
        node = stored_child(node, segment)
        return {false, nil} if node.nil? || node.expired?(now)
        own = node.expires_at
        expiry = own if own && (expiry.nil? || own < expiry)
      end
      {true, expiry}
    end

    # The same for something in an object.
    def expiry_within(object : Path, path : DottedPath?, now : Time) : {Bool, Time?}
      former = @former || return expiry_within(path ? object + path.to_segments : object, now)
      node = former.node || return {false, nil}
      expiry = {former.expiry, node.expires_at}.each.compact_map(&.itself).min?
      path.try do |keys|
        keys.size.times do |i|
          node = node.map?.try(&.get_bytes?(keys.segment_bytes(i)))
          return {false, nil} if node.nil? || node.expired?(now)
          own = node.expires_at
          expiry = own if own && (expiry.nil? || own < expiry)
        end
      end
      {true, expiry}
    end

    # Yields the paths of what is there at a pattern, whose keys are nil if they can be any, and the
    # version of each. Only looks at what `within` leads to, as far as that consists of keys. Returns how many nodes
    # it has looked at. If that is more than `max`, it has given up.
    def each_object(keys : Array(String?), within : Path, now : Time, max : Int64 = Int64::MAX, & : Path, UInt64 ->) : Int64
      # What comes after that can be at any depth.
      depth = within.index(&.is_a?(Pathological::RecursiveSegment)) || within.size
      stack = [{@root, Path.new}]
      looks = 0_i64
      while entry = stack.pop?
        node, path = entry
        if path.size == keys.size
          yield path, node.version
          next
        end
        map = node.map? || next
        wanted = keys[path.size] || (within[path.size].as?(Pathological::KeySegment).try(&.key) if path.size < depth)
        if wanted
          child = map[wanted]?
          stack << {child, path + [Pathological::KeySegment.new(wanted).as(Pathological::PathSegment)]} if child && !child.expired?(now)
        else
          looks += map.size
          return looks if looks > max
          map.each { |key, item| stack << {item, path + [Pathological::KeySegment.new(key).as(Pathological::PathSegment)]} unless item.expired?(now) }
        end
      end
      looks
    end

    # The version of something, or nil if it isn't there.
    def version_within(segments : Path, now : Time) : UInt64?
      live_node(segments, now).try(&.version)
    end

    # Like `trace`, for what is going to be changed.
    private def approach(undo : Undo, segments : Path, now : Time) : Bool
      current = @root
      @trail.clear
      undo.mark(segments)
      preserve(undo, current)
      @trail << current
      segments.each do |segment|
        child = stored_child(current, segment)
        return false if child.nil? || child.expired?(now)
        preserve(undo, child)
        visit(child, now)
        @trail << (current = child)
      end
      true
    end

    private def preserve(undo : Undo, node : Node) : Nil
      # Those that have the new version already are new, or have been preserved.
      undo.preserve(node) unless node.version == undo.version
    end

    private def mark(undo : Undo) : Nil
      @trail.each(&.version = undo.version)
      undo.changed = true
    end

    private def key_of(segment : Pathological::PathSegment) : String
      segment.as?(Pathological::KeySegment).try(&.key) || raise InvalidPathError.new("The paths of objects consist of keys only")
    end

    # --- Expiries that need the class of the object ---

    # Has to be called again when it has changed.
    def guard=(guard : Guard?) : Nil
      synchronize do
        @guard = guard
        entries = Array(ExpiryEntry).new
        {@heap, @guarded}.each do |heap|
          heap.each { |entry| entries << entry }
          heap.clear
        end
        entries.each { |entry| heap_for(entry.segments).push(entry.at, entry.segments) }
        count_bookkeeping
      end
    end

    private def heap_for(segments : Path) : ExpiryHeap
      guard = @guard || return @heap
      guard.object_size(segments) ? @guarded : @heap
    end

    # Whether something in a list may have expired by `now`. Nothing removes that, because it would renumber the
    # rest, and there is no reminder that could be relied on, because it moves. Once all of it is over, this returns true
    # only one more time.
    def hides_something?(now : Time) : Bool
      return false unless (hides = @hides) && hides[0] <= now
      @hides = nil if hides[1] < now
      true
    end

    # Whether a sweep might remove something, which can't be seen from versions.
    def sweep_due?(now : Time) : Bool
      @heap.peek?.try { |entry| entry.at <= now } || false
    end

    # Whether `take_due` would yield anything.
    def due?(now : Time) : Bool
      @guarded.peek?.try { |entry| entry.at <= now } || false
    end

    # Yields the paths of guarded nodes that have expired by `now`, once. They stay where they are.
    def take_due(now : Time, & : Path ->) : Nil
      while (entry = @guarded.peek?) && entry.at <= now
        @guarded.pop?
        node = stored_node(entry.segments)
        next unless node && node.queued_at == entry.at
        node.queued_at = nil
        if node.expired?(now)
          yield entry.segments
        else
          schedule(node, entry.segments)
        end
      end
      count_bookkeeping
    end

    # What became of a path that `take_due` has yielded: whether it is there and has expired, and so
    # has nothing above it.
    def still_due?(segments : Path, now : Time) : Bool
      node = @root
      segments.each_with_index do |segment, index|
        node = stored_child(node, segment) || return false
        return true if index == segments.size - 1 && node.expired?(now)
        return false if node.expired?(now)
      end
      # It has been given more time, or something else is there now.
      schedule(node, segments)
      false
    end

    # Has the sweep look at what `take_due` has yielded, unless something else is there by now.
    def remind(segments : Path) : Nil
      synchronize { stored_node(segments).try { |node| schedule(node, segments) if node.queued_at.nil? } }
    end

    # Notes that an ownership root was used, for eviction.
    def accessed(owner_key : String?, now : Time) : Nil
      synchronize { track_access(owner_key, now) }
    end

    # The number of nodes with an expiry that the sweep leaves alone.
    def guarded_size : Int32
      @guarded.size
    end
  end
end
