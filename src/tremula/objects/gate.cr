require "./pattern"
require "./instance"
require "./plugin"

module Tremula
  module Objects
    # Decides about what others do to the objects at `pattern`: whether they may, and whether the result
    # is valid.
    abstract class Gate
      Log = ::Log.for(self)

      # The gate isn't on this node.
      class MissingError < Failure
      end

      getter pattern : Pattern
      getter name : String
      # Whether it only counts and logs what it would refuse.
      getter? report : Bool
      # Something to compare the gates of different nodes with.
      getter digest = ""

      # How often it was asked, has refused something, and has failed.
      getter asked = Atomic(Int64).new(0_i64)
      getter refused = Atomic(Int64).new(0_i64)
      getter failed = Atomic(Int64).new(0_i64)
      # How often the application itself did something, so that it wasn't asked whether somebody may do that.
      getter unasked = Tally.new
      # Whether it wants to know what it has accepted before. See `Slot#accepted?`.
      property? remembers = false

      # A counter that threads don't get in each other's way with, as long as they use different slots.
      class Tally
        COUNTERS = 64
        # So that each is in a cache line of its own.
        STRIDE = 16

        @counts : Pointer(Atomic(Int64)) = Pointer(Atomic(Int64)).malloc(COUNTERS * STRIDE)

        def add(slot : Int32) : Nil
          (@counts + (slot % COUNTERS) * STRIDE).value.add(1_i64, :relaxed)
        end

        def get : Int64
          COUNTERS.times.sum(0_i64) { |i| (@counts + i * STRIDE).value.get }
        end
      end

      # Lets one message through in a second.
      private class Throttle
        INTERVAL = 1.second
        @last : Time::Instant?
        @left_out = 0
        @mutex = Sync::Mutex.new

        # Yields how many have been left out before this one, or not at all.
        def pass(& : Int32 ->) : Nil
          left_out = @mutex.synchronize do
            now = Time.instant
            if (last = @last) && now - last < INTERVAL
              @left_out += 1
              return
            end
            @last = now
            @left_out.tap { @left_out = 0 }
          end
          yield left_out
        end
      end

      @problems = Throttle.new

      def initialize(@pattern : Pattern, @name : String, @report : Bool = false)
      end

      abstract def checks? : Bool
      abstract def authorizes? : Bool
      # Return why not. Raise `Failure` if that can't be found out.
      abstract def check(invocation : Invocation, change : ChangeOf) : Refusal?
      abstract def authorize(invocation : Invocation, access : AccessTo) : Refusal?

      # What it costs to ask, besides what the gate itself does. See `Work`.
      def overhead : Int64
        500_i64
      end

      def key : {String, String}
        {@pattern.text, @name}
      end

      # As the other nodes know it.
      def plugin : Plugin
        Plugin.new(@pattern.text, @name, @digest, interfaces: interfaces, report: @report)
      end

      private def interfaces : Array(String)
        {"change-gate" => checks?, "access-gate" => authorizes?}.select { |_, there| there }.keys
      end

      # Logs a refusal or failure, unless there was one just now.
      def log(message : String) : Nil
        @problems.pass do |left_out|
          Log.warn { "Gate #{@name} of #{@pattern.text}: #{message}#{" (and #{left_out} more before)" if left_out > 0}" }
        end
      end

      def to_value : Value
        Hash(String, Value){
          "pattern" => @pattern.text,
          "name"    => @name,
          "mode"    => @report ? "report" : "enforce",
          "digest"  => @digest,
          "asked"   => @asked.get,
          "refused" => @refused.get,
          "failed"  => @failed.get,
          "unasked" => @unasked.get,
        }
      end
    end

    # One that is part of a component.
    class PluginGate < Gate
      getter object_class : ObjectClass

      def initialize(@object_class : ObjectClass, report : Bool)
        super(@object_class.pattern, @object_class.name, report)
        @digest = @object_class.digest
      end

      def checks? : Bool
        @object_class.checks?
      end

      def authorizes? : Bool
        @object_class.authorizes?
      end

      def overhead : Int64
        @object_class.limits.isolated ? ObjectClass::NEW_INSTANCE : super
      end

      def plugin : Plugin
        @object_class.plugin(report?)
      end

      def check(invocation : Invocation, change : ChangeOf) : Refusal?
        @object_class.check(invocation, change)
      end

      def authorize(invocation : Invocation, access : AccessTo) : Refusal?
        @object_class.authorize(invocation, access)
      end
    end

    # Lets only methods change something.
    class MethodsGate < Gate
      NAME = "methods-only"

      def initialize(pattern : Pattern)
        super(pattern, NAME)
      end

      def plugin : Plugin
        Plugin.new(@pattern.text, NAME, interfaces: interfaces)
      end

      def checks? : Bool
        true
      end

      def authorizes? : Bool
        false
      end

      def check(invocation : Invocation, change : ChangeOf) : Refusal?
        Refusal.new(NAME, "only methods can change this") unless change.operation.in?("call", "inspect")
      end

      def authorize(invocation : Invocation, access : AccessTo) : Refusal?
      end
    end

    # Stands for one that this node should have.
    class MissingGate < Gate
      getter? checks : Bool
      getter? authorizes : Bool

      def initialize(plugin : Plugin)
        super(Pattern.new(plugin.pattern), plugin.name)
        @checks = plugin.checks?
        @authorizes = plugin.authorizes?
      end

      def check(invocation : Invocation, change : ChangeOf) : Refusal?
        missing
      end

      def authorize(invocation : Invocation, access : AccessTo) : Refusal?
        missing
      end

      private def missing : NoReturn
        raise MissingError.new("this node doesn't have it")
      end
    end
  end
end
