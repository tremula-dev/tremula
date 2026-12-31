require "./pattern"
require "./instance"

module Tremula
  module Objects
    # The entry of the log that tells copies which gates the objects of the slot need. Its value is a
    # list of `Registration`s.
    GATES = "object.gates"

    # What copies know about a gate that they may not have. They refuse then what they can't check.
    record Registration, pattern : String, name : String, checks : Bool, authorizes : Bool do
      def to_value : Value
        [@pattern, @name, @checks, @authorizes] of Value
      end

      def self.from_value(raw : Value) : Registration
        pattern, name, checks, authorizes = raw.as(Array(Value))
        new(pattern.as(String), name.as(String), checks.as(Bool), authorizes.as(Bool))
      end
    end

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
      # Whether it wants to know what it has accepted before. See `Slot#accepted?`.
      property? remembers = false

      # One message in this time.
      LOG_INTERVAL = 1.second
      @logged_at : Time::Instant?
      @unlogged = 0
      @log_mutex = Sync::Mutex.new

      def initialize(@pattern : Pattern, @name : String, @report : Bool = false)
      end

      abstract def checks? : Bool
      abstract def authorizes? : Bool
      # Return why not. Raise `Failure` if that can't be found out.
      abstract def check(invocation : Invocation, change : ChangeOf) : Refusal?
      abstract def authorize(invocation : Invocation, access : AccessTo) : Refusal?

      # How long one decision may take.
      def time : Time::Span
        Limits.new.time
      end

      def key : {String, String}
        {@pattern.text, @name}
      end

      def registration : Registration
        Registration.new(@pattern.text, @name, checks?, authorizes?)
      end

      # Logs a refusal or failure, unless there was one just now.
      def log(message : String) : Nil
        left_out = @log_mutex.synchronize do
          now = Time.instant
          if (last = @logged_at) && now - last < LOG_INTERVAL
            @unlogged += 1
            return
          end
          @logged_at = now
          @unlogged.tap { @unlogged = 0 }
        end
        Log.warn { "Gate #{@name} of #{@pattern.text}: #{message}#{" (and #{left_out} more before)" if left_out > 0}" }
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

      def time : Time::Span
        @object_class.limits.time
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

      def initialize(registration : Registration)
        super(Pattern.new(registration.pattern), registration.name)
        @checks = registration.checks
        @authorizes = registration.authorizes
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
