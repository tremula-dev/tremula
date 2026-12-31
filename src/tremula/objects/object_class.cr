require "sync"
require "digest/sha256"
require "./gate"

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
      @component_hash : String
      @settings_hash : String?
      # What it can do.
      getter? methods : Bool
      getter? expires : Bool
      getter? checks : Bool
      getter? authorizes : Bool

      @component : Awsm::Component::CompiledComponent
      @idle = Array(Instance).new
      @mutex = Sync::Mutex.new

      # Raises if this isn't a class.
      def initialize(@pattern : Pattern, component : Bytes, @limits : Limits = Limits.new, name : String? = nil, @settings : Bytes? = nil, ready : Int32 = 1)
        @component_hash = Digest::SHA256.hexdigest(component)
        @settings_hash = @settings.try { |bytes| Digest::SHA256.hexdigest(bytes) }
        @digest = Digest::SHA256.hexdigest(&.update(component).update(@settings || Bytes.empty))[0, 12]
        @name = name || @digest
        @component = Awsm::Component.load(component)
        # Otherwise the first calls would wait for that, and everybody else who uses their slots, too.
        @component.precompile(metered: true)
        first = Instance.new(@component, @limits, @settings)
        @methods = first.methods?
        @expires = first.expires?
        @checks = first.checks?
        @authorizes = first.authorizes?
        raise Failure.new("it has none of the interfaces that Tremula calls") unless behaves? || gate?
        give_back(first)
        # Every thread can be in a call at the same time.
        (Math.min(ready, MAX_IDLE) - 1).times { give_back(Instance.new(@component, @limits, @settings)) } unless @limits.isolated
      end

      # How many instances are ready to be called.
      def idle : Int32
        @mutex.synchronize { @idle.size }
      end

      # Whether its objects do something, which only one class can decide.
      def behaves? : Bool
        @methods || @expires
      end

      def gate? : Bool
        @checks || @authorizes
      end

      # As the other nodes know it.
      def plugin(report : Bool = false) : Plugin
        interfaces = {"object" => @methods, "expiry" => @expires, "change-gate" => @checks, "access-gate" => @authorizes}.select { |_, there| there }.keys
        Plugin.new(
          @pattern.text, @name, @component_hash, @settings_hash, interfaces, report,
          @limits.instructions.to_i64, @limits.time.total_milliseconds.to_i64, @limits.isolated
        )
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

    # The classes and gates that a node has. All nodes of a cluster should have the same.
    class Classes
      NONE = new

      getter all = Array(ObjectClass).new
      # In the order in which they are asked.
      getter gates = Array(Gate).new
      # What the cluster should no longer ask for, by pattern and name.
      getter dropped = Set({String, String}).new
      # Those that have something to do when parts of their objects expire.
      getter expiring = Array(ObjectClass).new

      # With `report`, it refuses nothing as a gate, but only counts and logs that.
      def add(object_class : ObjectClass, report : Bool = false) : Nil
        if object_class.behaves? && (other = @all.find { |known| known.behaves? && known.pattern.overlaps?(object_class.pattern) })
          raise ArgumentError.new("Objects can't be of two classes: #{other.pattern.text} and #{object_class.pattern.text}")
        end
        raise ArgumentError.new("#{object_class.name} is no gate, so it can't have mode=report") if report && !object_class.gate?
        check_name(object_class.pattern, object_class.name)
        @gates << PluginGate.new(object_class, report) if object_class.gate?
        @all << object_class
        @expiring << object_class if object_class.expires?
      end

      # Lets only methods change the objects.
      def only_methods(pattern : Pattern) : Nil
        check_name(pattern, MethodsGate::NAME)
        @gates << MethodsGate.new(pattern)
      end

      private def check_name(pattern : Pattern, name : String) : Nil
        raise ArgumentError.new("There are two plugins called #{name} for #{pattern.text}") if plugins.any?(&.key.==({pattern.text, name}))
      end

      # What this node has, as the others know it.
      def plugins : Array(Plugin)
        @gates.map(&.plugin) + @all.reject(&.gate?).map(&.plugin)
      end

      # What the cluster knows once this node has joined: what it has takes the place of what had the same name.
      def update(known : Array(Plugin)) : Array(Plugin)
        result = known.reject { |plugin| @dropped.includes?(plugin.key) }
        plugins.each do |plugin|
          if index = result.index { |other| other.key == plugin.key }
            result[index] = plugin
          else
            result << plugin
          end
        end
        result
      end

      # Adds a class from `PATTERN=FILE`, which can be followed by `,settings=FILE`, `,mode=report`, and
      # `,name=NAME`.
      def add(spec : String, limits : Limits, ready : Int32 = 1) : Nil
        pattern, file, options = Classes.parse(spec)
        settings = options["settings"]?.try { |path| Classes.read(path) }
        name = options["name"]? || File.basename(file, File.extname(file))
        report = case mode = options["mode"]? || "enforce"
                 when "enforce" then false
                 when "report"  then true
                 else                raise ArgumentError.new("The mode of #{name} must be enforce or report, not #{mode}")
                 end
        add(ObjectClass.new(Pattern.new(pattern), Classes.read(file), limits, name, settings, ready), report)
      rescue ex : Awsm::Error::Base | Failure
        raise ArgumentError.new("Can't use #{name} for #{pattern}: #{ex.message}")
      end

      # Lets the cluster forget about a plugin, from `PATTERN=NAME`.
      def drop(spec : String) : Nil
        pattern, _, name = spec.partition('=')
        raise ArgumentError.new("Invalid gate #{spec.inspect} (expected PATTERN=NAME)") if pattern.empty? || name.empty?
        raise ArgumentError.new("#{spec} can't be dropped while it is configured") if plugins.any?(&.key.==({pattern, name}))
        @dropped << {pattern, name}
      end

      # :nodoc:
      def self.parse(spec : String) : {String, String, Hash(String, String)}
        pattern, _, rest = spec.partition('=')
        file, *options = rest.split(',')
        raise ArgumentError.new("Invalid class #{spec.inspect} (expected PATTERN=FILE)") if pattern.empty? || file.empty?
        pairs = options.to_h do |option|
          name, _, value = option.partition('=')
          raise ArgumentError.new("Invalid class #{spec.inspect}: unknown option #{option.inspect}") if value.empty? || !name.in?("settings", "mode", "name")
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
        @all.empty? && @gates.empty?
      end
    end
  end
end
