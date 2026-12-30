require "./shard"

module Tremula
  # What objects with behaviour need of a shard (see `Objects`): several changes that can be undone
  # at little cost, and expiries that aren't carried out by the sweep.
  class Shard
    # Which nodes only the class of an object may remove once they have expired.
    abstract class Guard
      # The number of segments that lead to the object, or nil if the sweep can take the node.
      abstract def object_size(segments : Path) : Int32?
    end

    # What a transaction has changed so far. Only touched nodes are part of it, so it doesn't matter
    # how large the object is.
    private class Undo
      record State, node : Node, version : UInt64, expires_at : Time?, idle_ttl_ms : Int64?, own_bytes : Int64
      record Swap, parent : Node, key : String, old : Node?
      record Number, node : Node, old : Int64

      # All that a transaction changes gets the same version.
      getter version : UInt64
      getter used_bytes : Int64
      getter? dirty : Bool
      getter states = Array(State).new
      # In the order in which they were made, because one can be about what another one put there.
      getter changes = Array(Swap | Number).new
      getter reminders = Array({Node, Path}).new
      property? changed = false

      def initialize(@version, @used_bytes, @dirty)
      end
    end

    @undo : Undo?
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
      synchronize do
        raise ArgumentError.new("Transactions can't be nested") if @undo
        @undo = undo = Undo.new(@version + 1, @used_bytes, @dirty)
        done = false
        begin
          done = yield
        ensure
          @undo = nil
          if done && undo.changed?
            keep(undo)
          else
            take_back(undo)
          end
        end
        undo.changed? && done
      end
    end

    private def keep(undo : Undo) : Nil
      @version = undo.version
      @dirty = true
      undo.changes.each { |change| change.old.try(&.release!(@slab)) if change.is_a?(Undo::Swap) }
      undo.reminders.each { |node, segments| schedule(node, segments) }
    end

    private def take_back(undo : Undo) : Nil
      undo.changes.reverse_each do |change|
        case change
        in Undo::Number then change.node.value = change.old
        in Undo::Swap
          map = change.parent.map?.not_nil!
          map[change.key]?.try(&.release!(@slab))
          if old = change.old
            map[change.key] = old
          else
            map.delete(change.key)
          end
        end
      end
      undo.states.reverse_each do |state|
        node = state.node
        node.version = state.version
        node.expires_at = state.expires_at
        node.idle_ttl_ms = state.idle_ttl_ms
        node.own_bytes = state.own_bytes
      end
      settle(undo.used_bytes - @used_bytes)
      @dirty = undo.dirty?
      @trail.clear
    end

    # --- Within a transaction ---

    # Creates or replaces something, and the maps that lead there.
    def put_within(segments : Path, value : Value, expires_at : Time?, now : Time) : Nil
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
      swap(undo, @trail.last, key_of(segments[level]), node)
      mark(undo)
      undo.reminders << {target, segments} if expires_at
    end

    # Sets a number. If there is one already, it keeps its expiry.
    def assign_within(segments : Path, number : Int64, now : Time) : Nil
      undo = @undo.not_nil!
      return put_within(segments, number, nil, now) unless approach(undo, segments, now)
      node = @trail.last
      old = node.value.as?(Int64) || raise wrong_type(node, "an integer")
      undo.changes << Undo::Number.new(node, old)
      node.value = number
      mark(undo)
    end

    # Returns whether there was something.
    def remove_within(segments : Path, now : Time) : Bool
      undo = @undo.not_nil!
      return false unless approach(undo, segments, now)
      @trail.pop
      swap(undo, @trail.last, key_of(segments.last), nil)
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
      preserve(undo, node)
      node.expires_at = nil
      node.idle_ttl_ms = nil
    end

    # Yields what is there, if it hasn't expired. This is no reason to restart an idle expiry.
    def inspect_within(segments : Path, now : Time, & : Node? -> T) : T forall T
      yield live_node(segments, now)
    end

    # Like `trace`, for what is going to be changed.
    private def approach(undo : Undo, segments : Path, now : Time) : Bool
      current = @root
      @trail.clear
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
      return if node.version == undo.version
      undo.states << Undo::State.new(node, node.version, node.expires_at, node.idle_ttl_ms, node.own_bytes)
    end

    private def mark(undo : Undo) : Nil
      @trail.each(&.version = undo.version)
      undo.changed = true
    end

    # Puts `node` where another one may be. That is only released at the end.
    private def swap(undo : Undo, parent : Node, key : String, node : Node?) : Nil
      map = parent.map?.not_nil!
      old = node ? map[key]? : map.delete(key)
      undo.changes << Undo::Swap.new(parent, key, old)
      map[key] = node if node
      delta = (node ? 1 : 0) - (old ? 1 : 0)
      parent.own_bytes += delta * Node.entry_bytes(key)
      settle(delta * Node.entry_bytes(key) + (node.try(&.total_bytes) || 0_i64) - (old.try(&.total_bytes) || 0_i64))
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
