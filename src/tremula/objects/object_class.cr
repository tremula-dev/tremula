require "sync"
require "digest/sha256"
require "./gate"
require "./schema"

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

    # A component, and which objects it is for.
    class ObjectClass
      Log = ::Log.for(self)

      # No more than this many instances are kept.
      MAX_IDLE = 64

      getter pattern : Pattern
      getter limits : Limits
      # What metrics and errors call it.
      getter name : String
      # Of the component and its settings.
      getter digest : String
      # What it can do.
      getter? methods : Bool
      getter? expires : Bool
      getter? checks : Bool
      getter? authorizes : Bool

      @component : Awsm::Component::CompiledComponent
      @idle = Array(Instance).new
      @mutex = Sync::Mutex.new

      # Raises if this isn't a class.
      def initialize(@pattern : Pattern, component : Bytes, @limits : Limits = Limits.new, name : String? = nil, @settings : Bytes? = nil)
        @digest = Digest::SHA256.hexdigest(&.update(component).update(@settings || Bytes.empty))[0, 12]
        @name = name || @digest
        @component = Awsm::Component.load(component)
        first = Instance.new(@component, @limits, @settings)
        @methods = first.methods?
        @expires = first.expires?
        @checks = first.checks?
        @authorizes = first.authorizes?
        raise Failure.new("it has none of the interfaces that Tremula calls") unless behaves? || gate?
        give_back(first)
      end

      # Whether its objects do something, which only one class can decide.
      def behaves? : Bool
        @methods || @expires
      end

      def gate? : Bool
        @checks || @authorizes
      end

      def call(invocation : Invocation, method : String, arguments : Hash(String, Value)) : Value | Refusal
        use(&.call(invocation, method, arguments))
      end

      def expired(invocation : Invocation, path : String) : Refusal?
        use(&.expired(invocation, path))
      end

      def check(invocation : Invocation, change : ChangeOf) : Refusal?
        use(&.check(invocation, change))
      end

      def authorize(invocation : Invocation, access : AccessTo) : Refusal?
        use(&.authorize(invocation, access))
      end

      private def use(& : Instance -> T) : T forall T
        instance = @mutex.synchronize { @idle.pop? } || Instance.new(@component, @limits, @settings)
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

    # The classes and gates that a node knows. All nodes of a cluster should know the same.
    class Classes
      NONE = new

      getter all = Array(ObjectClass).new
      # In the order in which they are asked.
      getter gates = Array(Gate).new
      # Gates that slots should no longer ask for, by pattern and name.
      getter dropped = Set({String, String}).new
      # Those that have something to do when parts of their objects expire.
      getter expiring = Array(ObjectClass).new

      # With `report`, it refuses nothing as a gate, but only counts and logs that.
      def add(object_class : ObjectClass, report : Bool = false) : Nil
        if object_class.behaves? && (other = @all.find { |known| known.behaves? && known.pattern.overlaps?(object_class.pattern) })
          raise ArgumentError.new("Objects can't be of two classes: #{other.pattern.text} and #{object_class.pattern.text}")
        end
        raise ArgumentError.new("#{object_class.name} is no gate, so it can't have mode=report") if report && !object_class.gate?
        add_gate(PluginGate.new(object_class, report)) if object_class.gate?
        @all << object_class
        @expiring << object_class if object_class.expires?
      end

      # Lets only methods change the objects.
      def only_methods(pattern : Pattern) : Nil
        add_gate(MethodsGate.new(pattern))
      end

      private def add_gate(gate : Gate) : Nil
        raise ArgumentError.new("There are two gates called #{gate.name} for #{gate.pattern.text}") if @gates.any?(&.key.==(gate.key))
        @gates << gate
      end

      # Adds a class from `PATTERN=FILE`, which can be followed by `,settings=FILE`, `,mode=report`, and
      # `,name=NAME`.
      def add(spec : String, limits : Limits) : Nil
        pattern, file, options = Classes.parse(spec, "class", {"settings", "mode", "name"})
        settings = options["settings"]?.try { |path| Classes.read(path) }
        add(pattern, Classes.read(file), limits, options, settings, options["name"]? || File.basename(file, File.extname(file)))
      end

      # Adds a schema from `PATTERN=FILE`, which can be followed by `,mode=report` and `,name=NAME`.
      def add_schema(spec : String, limits : Limits) : Nil
        pattern, file, options = Classes.parse(spec, "schema", {"mode", "name"})
        add(pattern, Schema.component, limits, options, Classes.read(file), options["name"]? || File.basename(file, File.extname(file)))
      end

      private def add(pattern : String, component : Bytes, limits : Limits, options : Hash(String, String), settings : Bytes?, name : String) : Nil
        report = case mode = options["mode"]? || "enforce"
                 when "enforce" then false
                 when "report"  then true
                 else                raise ArgumentError.new("The mode of #{name} must be enforce or report, not #{mode}")
                 end
        add(ObjectClass.new(Pattern.new(pattern), component, limits, name, settings), report)
      rescue ex : Awsm::Error::Base | Failure
        raise ArgumentError.new("Can't use #{name} for #{pattern}: #{ex.message}")
      end

      # Lets slots forget about a gate, from `PATTERN=NAME`.
      def drop(spec : String) : Nil
        pattern, _, name = spec.partition('=')
        raise ArgumentError.new("Invalid gate #{spec.inspect} (expected PATTERN=NAME)") if pattern.empty? || name.empty?
        raise ArgumentError.new("#{spec} can't be dropped while it is configured") if @gates.any?(&.key.==({pattern, name}))
        @dropped << {pattern, name}
      end

      # :nodoc:
      def self.parse(spec : String, what : String, known : Enumerable(String)) : {String, String, Hash(String, String)}
        pattern, _, rest = spec.partition('=')
        file, *options = rest.split(',')
        raise ArgumentError.new("Invalid #{what} #{spec.inspect} (expected PATTERN=FILE)") if pattern.empty? || file.empty?
        pairs = options.to_h do |option|
          name, _, value = option.partition('=')
          raise ArgumentError.new("Invalid #{what} #{spec.inspect}: unknown option #{option.inspect}") if value.empty? || !known.includes?(name)
          {name, value}
        end
        {pattern, file, pairs}
      end

      # :nodoc:
      def self.read(path : String) : Bytes
        File.read(path).to_slice
      rescue ex : IO::Error
        raise ArgumentError.new("Can't read #{path}: #{ex.message}")
      end

      # The class that has the methods of an object, or deals with what expires.
      def find(segments : Shard::Path) : ObjectClass?
        @all.find { |object_class| object_class.behaves? && object_class.pattern.matches?(segments) }
      end

      def empty? : Bool
        @all.empty? && @gates.empty? && @dropped.empty?
      end
    end
  end
end
