require "./shard"

module Tremula
  # Undoing writes at a cost that depends on what they change, not on what is there already.
  #
  # While there is an `Undo`, nothing that is replaced or removed is freed. Each change adds a step that
  # knows the other of the two states, before and after, and can exchange them. So the data can be put
  # back to how it was and forth again, as often as somebody wants to look at one of them.
  class Shard
    private class Undo
      # What a node has besides its content. Every write notes this for each node on its way, so it doesn't get
      # an object of its own. It has nothing to do with the steps, so either can be exchanged first.
      struct NodeState
        def initialize(@node : Node)
          @version = @node.version
          @expires_at = @node.expires_at
          @idle_ttl_ms = @node.idle_ttl_ms
          @own_bytes = @node.own_bytes
        end

        getter node : Node
        getter expires_at : Time?

        # Whether it has another expiry now.
        def moved? : Bool
          @node.expires_at != @expires_at
        end

        # Gives this to the node, and returns what that had.
        def exchange : NodeState
          current = NodeState.new(@node)
          @node.version = @version
          @node.expires_at = @expires_at
          @node.idle_ttl_ms = @idle_ttl_ms
          @node.own_bytes = @own_bytes
          current
        end
      end

      abstract class Step
        # How deep what it changes is: 0 for the root. See `Places`.
        property depth = 0

        # Exchanges what was there before the change with what came of it.
        abstract def toggle : Nil

        # How many things that is.
        def weight : Int32
          1
        end

        # Frees the state that isn't in use.
        def release(slab : SlabAllocator) : Nil
        end
      end

      # What a map has for a key. Has to be made before that changes.
      class ChildStep < Step
        # Where that is in the table of the map, if it has one. There, the order depends on where everything is, so it has
        # to go back to the same place.
        @index : Int32
        @slot : FlatMap::Slot(Node)?
        # Otherwise, whether what is removed is the first of two.
        @first : Bool

        def initialize(@map : MapData, @key : String, @other : Node?)
          @index = @map.slot_of(@key)
          @slot = @map.slot_at(@index) if @index >= 0
          @first = @map.first_of_two?(@key)
        end

        getter key : String
        getter other : Node?

        def toggle : Nil
          if slot = @slot
            @slot = current = @map.exchange_slot(@index, slot)
            @other = current.value
            return
          end
          current = @map[@key]?
          if other = @other
            @first && current.nil? ? @map.put_first(@key, other) : (@map[@key] = other)
          else
            @first = @map.first_of_two?(@key)
            @map.delete(@key)
          end
          @other = current
        end

        def release(slab : SlabAllocator) : Nil
          @other.try(&.release!(slab))
        end
      end

      # A map with two entries keeps them in their order, and a larger one has a table instead. That is also replaced
      # when it is full.
      class RebuiltStep < Step
        def initialize(@map : MapData)
          @other = @map.layout
          @back = true
        end

        def toggle : Nil
          @other = @map.exchange_layout(@other, @back)
          @back = !@back
        end
      end

      # What a node contains. If the other content is a copy of it, it isn't `owned`.
      class ContentStep < Step
        def initialize(@node : Node, @owned : Bool)
          @other = @node.value
        end

        # Whether there could be anything below, before or after.
        def map? : Bool
          @other.is_a?(MapData) || @node.value.is_a?(MapData)
        end

        def toggle : Nil
          @other, @node.value = @node.value, @other
        end

        def release(slab : SlabAllocator) : Nil
          case other = @other
          when SlabHandle then slab.free(other)
          when MapData    then other.each_value(&.release!(slab)) if @owned
          when ListData   then other.each(&.release!(slab)) if @owned
          end
        end
      end

      # All of the data.
      class RootStep < Step
        def initialize(@shard : Shard, @other : Node)
        end

        def toggle : Nil
          @other = @shard.exchange_root(@other)
        end
      end

      # The score of a member before and after.
      record Score, member : Value, before : Float64?, after : Float64?

      class ScoresStep < Step
        def initialize(@set : Data::SortedSetData, @changes : Array(Score))
          @after = true
        end

        def weight : Int32
          # They have to be put in order.
          @changes.size * 4
        end

        def toggle : Nil
          if @after
            @changes.each { |change| assign(change.member, change.before) }
          else
            @changes.each { |change| assign(change.member, change.after) }
          end
          @after = !@after
        end

        private def assign(member : Value, score : Float64?) : Nil
          score ? @set.add(member, score) : @set.remove(member)
        end
      end

      class StreamStep < Step
        def initialize(@stream : Data::StreamData, @change : Data::StreamData::Change)
          @after = true
        end

        def weight : Int32
          1 + @change.removed.size
        end

        def toggle : Nil
          @after ? @stream.take_back(@change) : @stream.repeat(@change)
          @after = !@after
        end
      end

      class SeriesStep < Step
        def initialize(@series : Data::TimeSeriesData, @change : Data::TimeSeriesData::Change)
          @after = true
        end

        def weight : Int32
          # A sample that isn't the last has to be put between others.
          1 + @change.removed.size + Math.min(@change.index, @series.samples.size) // 1024
        end

        def toggle : Nil
          @after ? @series.take_back(@change) : @series.repeat(@change)
          @after = !@after
        end
      end

      # Where to go back to.
      record Point, marks : Int32, states : Int32, steps : Int32, reminders : Int32, dead : Int32, fresh : Int32, version : UInt64, used_bytes : Int64, dirty : Bool, flushed : Bool, clock : Time

      getter states = Array(NodeState).new(8)
      getter steps = Array(Step).new(4)
      # Nodes that were removed from or added to a list, which can only be freed at the end.
      getter dead = Array(Node).new
      getter fresh = Array(Node).new
      getter reminders = Array({Node, Path}).new
      # All that a method changes gets the same version.
      property version = 0_u64
      property? changed = false
      property? flushed = false
      # Whether the data is as before the changes at the moment.
      getter? rewound = false
      # The version before all changes.
      getter start : UInt64

      def initialize(@start : UInt64)
      end

      # Makes this ready for the next write. What it still refers to, that keeps in memory.
      def reuse(@start : UInt64) : self
        # Something large may have been the last.
        @states.size > MAX_KEPT ? (@states = Array(NodeState).new(8)) : @states.clear
        @marks.size > MAX_KEPT ? (@marks = Array(Mark).new(4)) : @marks.clear
        forget_places
        @steps.size > MAX_KEPT ? (@steps = Array(Step).new(4)) : @steps.clear
        @dead.clear
        @fresh.clear
        @reminders.clear
        @gaps.clear
        @own.clear
        @version = 0_u64
        @changed = @flushed = @rewound = false
        self
      end

      private MAX_KEPT = 256

      def preserve(node : Node) : Nil
        @states << NodeState.new(node)
      end

      # A node can be there more than once, so going back begins with the last.
      def toggle_states(from : Int32 = 0) : Nil
        (@states.size - 1).downto(from) { |i| exchange_state(i) }
      end

      def exchange_state(i : Int32) : Nil
        @states.unsafe_put(i, @states.unsafe_fetch(i).exchange)
      end

      def rewind : Nil
        return if @rewound
        toggle_states
        @steps.reverse_each(&.toggle)
        @rewound = true
      end

      def forward : Nil
        return unless @rewound
        @states.size.times { |i| exchange_state(i) }
        @steps.each(&.toggle)
        @rewound = false
      end
    end

    @undo : Undo?
    # Left by the last write for the next.
    @spare_undo : Undo?

    # Runs a write that may turn out to be unwanted. It is undone if the block returns false or raises.
    # These can be nested.
    def attempt(& : -> Bool) : Bool
      synchronize do
        outer = @undo
        undo = outer || new_undo
        @undo = undo
        undo.disown if outer
        point = point_of(undo)
        done = false
        begin
          done = yield
        ensure
          undo.forward
          take_back(undo, point) unless done
          @undo = outer
          if outer.nil?
            keep(undo) if done
            # Also so that it doesn't keep what it refers to in memory.
            @spare_undo = undo.reuse(0_u64)
          end
        end
        done
      end
    end

    # A step that changes the last node of `@trail`, unless something else is said.
    private def add_step(undo : Undo, step : Undo::Step, depth : Int32 = @trail.size - 1) : Nil
      undo.add(step, depth)
    end

    private def new_undo : Undo
      undo = @spare_undo.try(&.reuse(@version)) || Undo.new(@version)
      @spare_undo = nil
      undo
    end

    # Runs the block with the data as it was before the current `attempt`. It must not change anything.
    def as_before(& : -> T) : T forall T
      undo = @undo.not_nil!
      rewound = undo.rewound?
      undo.rewind
      begin
        yield
      ensure
        undo.forward unless rewound
      end
    end

    # How many things `as_before` has to exchange, and once more to go forward.
    def undo_weight : Int32
      @undo.not_nil!.weight
    end

    # Runs the block with the data as the current `attempt` has left it, within `as_before`.
    def as_after(& : -> T) : T forall T
      undo = @undo.not_nil!
      rewound = undo.rewound?
      undo.forward
      begin
        yield
      ensure
        undo.rewind if rewound
      end
    end

    # The version before the current `attempt`. What it has changed has a later one.
    def version_before : UInt64
      @undo.try(&.start) || @version
    end

    private def point_of(undo : Undo) : Undo::Point
      Undo::Point.new(undo.marks.size, undo.states.size, undo.steps.size, undo.reminders.size, undo.dead.size, undo.fresh.size, @version, @used_bytes, @dirty, undo.flushed?, @clock)
    end

    private def take_back(undo : Undo, point : Undo::Point) : Nil
      undo.disown
      undo.forget_places
      undo.marks.truncate(0, point.marks)
      undo.toggle_states(from: point.states)
      undo.states.truncate(0, point.states)
      (undo.steps.size - 1).downto(point.steps) { |i| undo.steps.unsafe_fetch(i).toggle }
      undo.steps.each(within: point.steps.., &.release(@slab))
      undo.fresh.each(within: point.fresh.., &.release!(@slab))
      undo.steps.truncate(0, point.steps)
      undo.fresh.truncate(0, point.fresh)
      undo.dead.truncate(0, point.dead)
      undo.reminders.truncate(0, point.reminders)
      undo.flushed = point.flushed
      @version = point.version
      @dirty = point.dirty
      settle(point.used_bytes - @used_bytes)
      @trail.clear
    end

    private def keep(undo : Undo) : Nil
      if undo.flushed?
        # Nothing has been written since, so there is only what was replaced.
        forget_all
      else
        undo.steps.each(&.release(@slab))
        undo.dead.each(&.release!(@slab))
      end
      several = undo.reminders.size > 1
      undo.reminders.each do |node, segments|
        # It may have been replaced since.
        schedule(node, segments) unless several && !stored_node(segments).same?(node)
      end
    end

    protected def exchange_root(root : Node) : Node
      old, @root = @root, root
      old
    end

    # Frees a node that was removed from a list, as soon as that is final. Returns its bytes.
    private def release_item(node : Node) : Int64
      undo = @undo || return node.release!(@slab)
      undo.dead << node
      node.total_bytes
    end
  end
end
