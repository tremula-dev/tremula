require "./shard_undo"

module Tremula
  # Looking at a single object as it was before the current attempt, at a cost that depends on what has happened to
  # it, and not on all that the attempt has done. A gate can be asked about each of thousands of objects.
  #
  # The attempt notes which path its writes are about. What comes of one within an object only has to do with that
  # one, so its steps can be taken back by themselves. Above objects, nothing is taken back, because the order in which
  # that happens matters there. It is enough to know what was first replaced on the way to an object.
  class Shard
    private class Undo
      # From here on, everything is about a path: one that was given, or something below that of another mark.
      record Mark, states : Int32, steps : Int32, path : Path?, dotted : Bytes, encoded : Bool, parent : Int32, key : String

      getter marks = Array(Mark).new(4)

      def mark(path : Path) : Nil
        @marks << Mark.new(@states.size, @steps.size, path, Bytes.empty, false, -1, "") unless @rewound
      end

      def mark(path : DottedPath | Pathological::EncodedPath) : Nil
        @marks << Mark.new(@states.size, @steps.size, nil, path.bytes, path.is_a?(Pathological::EncodedPath), -1, "") unless @rewound
      end

      # For a child of what the mark `parent` is about. Returns the new mark.
      def mark_below(parent : Int32, key : String) : Int32
        @marks << Mark.new(@states.size, @steps.size, nil, Bytes.empty, false, parent, key)
        @marks.size - 1
      end

      # A step that changes something at this depth.
      def add(step : Step, depth : Int32) : Nil
        step.depth = depth
        @steps << step
      end

      # A path that writes were about, or what leads there. It ends at the depth of objects.
      class Place
        getter depth : Int32
        getter parent : Place?
        # Those that are about an object, or something in it.
        getter marks : Array(Int32) { Array(Int32).new }
        # The first step that has replaced what is here from above, and what was here until then.
        getter replaced = Int32::MAX
        getter former : Node?
        # Whether something that isn't a map took the place of one here, or the other way around. What is below has to be
        # taken back together with everything else.
        property? converted = false
        @children : Hash(String, Place)?

        def initialize(@depth : Int32 = 0, @parent : Place? = nil)
        end

        def [](key : String) : Place
          children = @children ||= Hash(String, Place).new
          children[key] ||= Place.new(@depth + 1, self)
        end

        def []?(key : String) : Place?
          @children.try(&.[key]?)
        end

        def replace(step : Int32, former : Node?) : Nil
          return if @replaced <= step
          @replaced = step
          @former = former
        end

        def at(depth : Int32) : Place
          place = self
          while place.depth > depth
            place = place.parent.not_nil!
          end
          place
        end
      end

      # What an attempt has done, by the objects at a depth.
      class Places
        getter root = Place.new
        getter depth : Int32
        # Whether any place is.
        @converted = false
        # When nodes expired before, if any of that has changed.
        @expiries : Hash(UInt64, Time?)?
        @size : {Int32, Int32, Int32}

        # Returns nil if something has happened that has to be taken back as a whole.
        def self.of(undo : Undo, depth : Int32) : Places?
          places = new(undo, depth)
          places if places.fill
        end

        private def initialize(@undo : Undo, @depth : Int32)
          @size = size
        end

        private def size : {Int32, Int32, Int32}
          {@undo.marks.size, @undo.states.size, @undo.steps.size}
        end

        def current?(depth : Int32) : Bool
          @depth == depth && @size == size
        end

        def fill : Bool
          marks, steps = @undo.marks, @undo.steps
          return false if @depth == 0 || marks.empty? || marks[0].steps > 0 || marks[0].states > 0
          # The place of each mark, and how deep that really is. Nil if it is in a list above objects, where none can be.
          found = Array({Place?, Int32}).new(marks.size)
          marks.each_with_index do |mark, i|
            place, depth = found_place = place_of(mark, found)
            found << found_place
            place.marks << i if place && depth >= @depth
            steps_of(i).each do |j|
              step = steps.unsafe_fetch(j)
              return false if step.is_a?(RootStep)
              if step.depth >= @depth
                # It would have to be about an object.
                return false if depth < @depth
                next
              end
              next unless place
              case step
              when ContentStep then @converted = place.at(step.depth).converted = true if step.map?
              when ChildStep   then place.at(step.depth)[step.key].replace(j, step.other)
              end
            end
          end
          note_expiries
          true
        end

        private def place_of(mark : Mark, found : Array({Place?, Int32})) : {Place?, Int32}
          if mark.parent >= 0
            place, depth = found[mark.parent]
            return {place && depth < @depth ? place[mark.key] : place, depth + 1}
          end
          place = @root
          if path = mark.path
            path.each(within: 0...Math.min(@depth, path.size)) do |segment|
              return {nil, path.size} unless segment.is_a?(Pathological::KeySegment)
              place = place[segment.key]
            end
            return {place, path.size}
          end
          path = (mark.encoded ? Pathological::EncodedPath.try_parse(mark.dotted) : DottedPath.try_parse(mark.dotted)).not_nil!
          Math.min(@depth, path.size).times { |i| place = place[String.new(path.segment_bytes(i))] }
          {place, path.size}
        end

        private def note_expiries : Nil
          return unless @undo.states.any?(&.moved?)
          @expiries = @undo.states.each_with_object(Hash(UInt64, Time?).new) do |state, expiries|
            expiries.put_if_absent(state.node.object_id, state.expires_at)
          end
        end

        private def expiry_of(node : Node) : Time?
          expiries = @expiries || return node.expires_at
          expiries.fetch(node.object_id) { node.expires_at }
        end

        private def steps_of(mark : Int32) : Range(Int32, Int32)
          following = @undo.marks[mark + 1]?
          @undo.marks[mark].steps...(following ? following.steps : @undo.steps.size)
        end

        private def states_of(mark : Int32) : Range(Int32, Int32)
          following = @undo.marks[mark + 1]?
          @undo.marks[mark].states...(following ? following.states : @undo.states.size)
        end

        # Whether this object can be taken back by itself.
        def separate?(object : Path) : Bool
          return true unless @converted
          place = @root
          object.each do |segment|
            return false if place.converted?
            place = place[segment.as(Pathological::KeySegment).key]? || return true
          end
          true
        end

        def place?(object : Path) : Place?
          object.reduce(@root.as(Place?)) { |place, segment| place.try(&.[segment.as(Pathological::KeySegment).key]?) }
        end

        # What was there, with all of its changes, and when it expired because of what it was in.
        def find(root : Node, object : Path, now : Time) : {Node?, Time?}
          node, place = root, @root.as(Place?)
          expiry : Time? = nil
          # Whatever came after this step has happened to something else, which took the place of what was there.
          last = Int32::MAX
          object.each_with_index do |segment, i|
            key = segment.as(Pathological::KeySegment).key
            place = place.try(&.[key]?)
            if place && place.replaced < last
              last = place.replaced
              node = place.former || return {nil, nil}
            else
              node = node.map?.try(&.[key]?) || return {nil, nil}
            end
            next if i == object.size - 1
            own = expiry_of(node) || next
            return {nil, nil} if own <= now
            expiry = own if expiry.nil? || own < expiry
          end
          {node, expiry}
        end

        def weight(place : Place) : Int32
          place.marks.sum(0) do |mark|
            states_of(mark).size + steps_of(mark).sum(0) { |i| (step = @undo.steps.unsafe_fetch(i)).depth >= @depth ? step.weight : 1 }
          end
        end

        def rewind(place : Place) : Nil
          place.marks.reverse_each do |mark|
            states_of(mark).reverse_each { |i| @undo.exchange_state(i) }
            steps_of(mark).reverse_each { |i| toggle(i) }
          end
        end

        def forward(place : Place) : Nil
          place.marks.each do |mark|
            states_of(mark).each { |i| @undo.exchange_state(i) }
            steps_of(mark).each { |i| toggle(i) }
          end
        end

        private def toggle(i : Int32) : Nil
          step = @undo.steps.unsafe_fetch(i)
          step.toggle if step.depth >= @depth
        end
      end

      # A few small writes are taken back faster than this is made.
      private def few? : Bool
        @marks.size < 2 || (@marks.size < 16 && weight < 200)
      end

      def weight : Int32
        @states.size + @steps.sum(&.weight)
      end

      # Yields if this has to be made first.
      def places(depth : Int32, &) : Places?
        return if @rewound || few?
        if places = @places
          return places if places.current?(depth)
        elsif @whole == depth
          return
        end
        yield
        places = @places = Places.of(self, depth)
        @whole = places ? -1 : depth
        places
      end

      def forget_places : Nil
        @places = nil
        @whole = -1
      end

      @places : Places?
      # The depth at which everything has to be taken back as a whole.
      @whole = -1
    end

    # An object as it was before the current attempt, and when it expired because of what it was in.
    private record Former, node : Node?, expiry : Time?

    # Set while somebody looks at it.
    @former : Former?

    # Like `as_before`, but the block may only look at this object, with those methods that are given it by itself.
    def as_before(object : Path, now : Time, & : -> T) : T forall T
      places = @undo.not_nil!.places(object.size) { }
      return as_before { yield } unless places && places.separate?(object)
      place = places.place?(object)
      node, expiry = places.find(@root, object, now)
      places.rewind(place) if place
      begin
        @former = Former.new(node.try(&.expired?(now)) ? nil : node, expiry)
        yield
      ensure
        @former = nil
        places.forward(place) if place
      end
    end

    # How many things that has to exchange, and once more to go forward.
    def undo_weight(object : Path) : Int32
      extra = 0
      # Looking for the steps of each object isn't more than going there and back a few times.
      places = @undo.not_nil!.places(object.size) { extra = 4 * undo_weight }
      return extra + undo_weight unless places && places.separate?(object)
      extra + (places.place?(object).try { |place| places.weight(place) } || 0) + object.size
    end

    # The object, or what it was if somebody looks at that.
    private def object_node(object : Path, now : Time) : Node?
      former = @former
      former ? former.node : live_node(object, now)
    end
  end
end
