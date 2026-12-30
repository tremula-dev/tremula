require "sync"
require "./instance"

module Tremula
  module Objects
    # How much a call may do.
    record Limits,
      # In units of awsm, about one for each instruction.
      instructions : UInt64 = 10_000_000_u64,
      # Checked whenever a call uses the tree. In between, only `instructions` ends it.
      time : Time::Span = 50.milliseconds,
      # Of 64 KiB.
      memory_pages : UInt64 = 256_u64,
      # Whether each call gets a new instance. It can't find anything then that another one has left in
      # memory, but it takes a few hundred times longer.
      isolated : Bool = false

    # Where the objects of a class are, such as `sales.*`.
    struct Pattern
      getter text : String
      getter size : Int32
      # Nil matches any key.
      @keys : Array(String?)

      def initialize(@text : String)
        @keys = @text.split('.').map { |key| key unless key == "*" }
        unless @keys.all? { |key| key.nil? || (!key.empty? && key.each_byte.all? { |byte| Paths.key_byte?(byte) }) }
          raise ArgumentError.new("#{@text.inspect} is not a pattern of keys and *, such as sales.*")
        end
        @size = @keys.size
      end

      # Whether the first segments lead to an object.
      def matches?(segments : Shard::Path) : Bool
        return false if segments.size < @size
        @keys.each_with_index do |key, i|
          segment = segments.unsafe_fetch(i)
          return false unless segment.is_a?(Pathological::KeySegment) && (key.nil? || segment.key == key)
        end
        true
      end

      # Whether an object of one can be the same as, or part of, one of the other.
      def overlaps?(other : Pattern) : Bool
        @keys.zip?(other.keys) { |a, b| return false if a && b && a != b }
        true
      end

      protected getter keys

      def_equals @text
    end

    # A component, and which objects it is for.
    class ObjectClass
      Log = ::Log.for(self)

      # No more than this many instances are kept.
      MAX_IDLE = 64

      getter pattern : Pattern
      getter limits : Limits
      # Whether it has something to do when parts of its objects expire.
      getter? expires : Bool

      @component : Awsm::Component::CompiledComponent
      @idle = Array(Instance).new
      @mutex = Sync::Mutex.new

      # Raises if this isn't a class.
      def initialize(@pattern : Pattern, component : Bytes, @limits : Limits = Limits.new)
        @component = Awsm::Component.load(component)
        first = Instance.new(@component, @limits)
        @expires = first.expires?
        give_back(first)
      end

      def call(invocation : Invocation, method : String, arguments : Hash(String, Value)) : Value | Refusal
        use(&.call(invocation, method, arguments))
      end

      def expired(invocation : Invocation, path : String) : Refusal?
        use(&.expired(invocation, path))
      end

      private def use(& : Instance -> T) : T forall T
        instance = @mutex.synchronize { @idle.pop? } || Instance.new(@component, @limits)
        begin
          result = yield instance
        rescue ex
          # It can't be called again after that.
          instance.close
          raise ex
        end
        give_back(instance)
        result
      end

      private def give_back(instance : Instance) : Nil
        kept = !@limits.isolated && @mutex.synchronize { @idle.size < MAX_IDLE && @idle.push(instance) }
        instance.close unless kept
      end
    end

    # The classes that a node knows. All nodes of a cluster should know the same.
    class Classes
      NONE = new

      getter all = Array(ObjectClass).new

      def add(object_class : ObjectClass) : Nil
        if other = @all.find(&.pattern.overlaps?(object_class.pattern))
          raise ArgumentError.new("Objects can't be of two classes: #{other.pattern.text} and #{object_class.pattern.text}")
        end
        @all << object_class
      end

      # Adds a class from `PATTERN=FILE`.
      def add(spec : String, limits : Limits) : Nil
        pattern, separator, file = spec.partition('=')
        raise ArgumentError.new("Invalid class #{spec.inspect} (expected PATTERN=FILE)") if separator.empty? || file.empty?
        begin
          add(ObjectClass.new(Pattern.new(pattern), File.read(file).to_slice, limits))
        rescue ex : Awsm::Error::Base | IO::Error
          raise ArgumentError.new("Can't use #{file} as the class of #{pattern}: #{ex.message}")
        end
      end

      def find(segments : Shard::Path) : ObjectClass?
        @all.find(&.pattern.matches?(segments))
      end

      def empty? : Bool
        @all.empty?
      end
    end
  end
end
