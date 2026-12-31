require "sync"
require "digest/sha256"
require "./gate"

module Tremula
  module Objects
    # How much a call may do.
    record Limits,
      # In units of awsm, about one for each instruction. What functions of Tremula do counts, too: see `Work`.
      instructions : UInt64 = 10_000_000_u64,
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
      # What it costs to make one, in the units of `Work`.
      NEW_INSTANCE = 500_000_i64

      getter pattern : Pattern
      getter limits : Limits
      # What metrics and errors call it.
      getter name : String
      # Of the component and its settings.
      getter digest : String
      @component_hash : String
      @settings_hash : String?
      # What it was made of.
      getter source : Bytes
      getter settings : Bytes?
      # Whether it isn't used any more.
      @retired = false
      # What it can do.
      getter? methods : Bool
      getter? expires : Bool
      getter? checks : Bool
      getter? authorizes : Bool

      @component : Awsm::Component::CompiledComponent
      @idle = Array(Instance).new
      @mutex = Sync::Mutex.new

      # Raises if this isn't a class.
      def initialize(@pattern : Pattern, @source : Bytes, @limits : Limits = Limits.new, name : String? = nil, @settings : Bytes? = nil, ready : Int32 = 1)
        component = @source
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
          @limits.instructions.to_i64, @limits.isolated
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
        kept = !@limits.isolated && @mutex.synchronize { !@retired && @idle.size < MAX_IDLE && @idle.push(instance) }
        instance.close unless kept
      end

      # Gives back the memory of instances that are ready. Calls that are still going on aren't disturbed.
      def retire : Nil
        idle = @mutex.synchronize do
          @retired = true
          @idle.dup.tap { @idle.clear }
        end
        idle.each(&.close)
      end
    end

    # What is attached to objects: what a node uses, or what the options of the server say.
    class Classes
      NONE = new

      getter all = Array(ObjectClass).new
      # In the order in which they are asked.
      getter gates = Array(Gate).new
      # The objects of classes that have something to do when parts of them expire.
      getter expiring = Array(Pattern).new
      # What should be there, but isn't on this node. Those that have to be asked have a `MissingGate`.
      getter missing = Array(Plugin).new

      # Puts together `plugins` from what has been loaded, in the order that they have. If a node lacks one, it can't be
      # asked, so everything that is up to it is refused.
      def self.arrange(plugins : Array(Plugin), loaded : Hash(String, Loaded)) : Classes
        result = new
        plugins.each do |plugin|
          pattern = Pattern.new(plugin.pattern)
          result.expiring << pattern if plugin.expires?
          if known = loaded[plugin.digest]?
            known.gate.try { |gate| result.gates << gate }
            known.object_class.try { |object_class| result.all << object_class }
          elsif plugin.component.nil?
            # Every node can do what is part of Tremula.
            result.gates << MethodsGate.new(pattern)
          else
            result.missing << plugin
          end
        end
        # What is missing comes first, because nothing else matters then.
        result.missing.reverse_each { |plugin| result.gates.unshift(MissingGate.new(plugin)) if plugin.required? }
        result
      end

      # The same with what these have.
      def arrange(plugins : Array(Plugin)) : Classes
        Classes.arrange(plugins, loaded)
      end

      # All that there is, by the digests of the plugins.
      def loaded : Hash(String, Loaded)
        result = Hash(String, Loaded).new
        @gates.each { |gate| result[gate.plugin.digest] = Loaded.new(gate.as?(PluginGate).try(&.object_class), gate) unless gate.is_a?(MissingGate) }
        @all.each { |object_class| result[object_class.plugin.digest] = Loaded.new(object_class, nil) unless object_class.gate? }
        result
      end

      # Raises if these can't be attached together.
      def self.check(plugins : Array(Plugin)) : Nil
        plugins.each_with_index do |plugin, i|
          raise ArgumentError.new("#{plugin.name} is no gate, so it can't have mode=report") if plugin.report && !plugin.checks? && !plugin.authorizes?
          pattern = Pattern.new(plugin.pattern)
          plugins.each(within: i + 1..) do |other|
            if plugin.behaves? && other.behaves? && pattern.overlaps?(Pattern.new(other.pattern))
              raise ArgumentError.new("Objects can't be of two classes: #{plugin.pattern} and #{other.pattern}")
            end
            raise ArgumentError.new("There are two plugins called #{plugin.name} for #{plugin.pattern}") if plugin.key == other.key
          end
        end
      end

      # With `report`, it refuses nothing as a gate, but only counts and logs that.
      def add(object_class : ObjectClass, report : Bool = false) : Nil
        Classes.check(plugins << object_class.plugin(report))
        @gates << PluginGate.new(object_class, report) if object_class.gate?
        @all << object_class
        @expiring << object_class.pattern if object_class.expires?
      end

      # Lets only methods change the objects.
      def only_methods(pattern : Pattern) : Nil
        gate = MethodsGate.new(pattern)
        Classes.check(plugins << gate.plugin)
        @gates << gate
      end

      # What there is, as the cluster knows it.
      def plugins : Array(Plugin)
        @gates.map(&.plugin) + @all.reject(&.gate?).map(&.plugin)
      end

      # Yields all components and settings.
      def each_blob(& : Bytes ->) : Nil
        @all.each do |object_class|
          yield object_class.source
          object_class.settings.try { |settings| yield settings }
        end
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

    # A plugin that is ready to use. What has only methods has no gate, and what is part of Tremula has no class.
    record Loaded, object_class : ObjectClass?, gate : Gate? do
      # From a component. Raises `ArgumentError` if that is no good, or isn't what `plugin` says.
      def self.new(plugin : Plugin, component : Bytes, settings : Bytes?, ready : Int32 = 1) : Loaded
        limits = Limits.new(instructions: plugin.instructions.to_u64, isolated: plugin.isolated)
        object_class = ObjectClass.new(Pattern.new(plugin.pattern), component, limits, plugin.name, settings, ready)
        # Another version of Tremula may find something else in it.
        found = object_class.plugin(plugin.report)
        raise ArgumentError.new("it is a component for #{found.interfaces.join(", ")}, not for #{plugin.interfaces.join(", ")}") unless found == plugin
        new(object_class, object_class.gate? ? PluginGate.new(object_class, plugin.report) : nil)
      rescue ex : Awsm::Error::Base | Failure
        raise ArgumentError.new(ex.message)
      end
    end
  end
end
