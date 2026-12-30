require "awsm-component-runtime"
require "awsm-wasi"
require "./invocation"
require "./values"

module Tremula
  module Objects
    # A class did something that ends its instance: a trap, or more than it is allowed to do.
    class Failure < Exception
    end

    # What a method returned instead of an answer.
    record Refusal, code : String, message : String

    # A running copy of a component, for one call at a time. It costs a lot more to make one than to call
    # it, so they are used again.
    class Instance
      alias V = Awsm::Component::V

      INTERFACE = "tremula:object/%s@0.1.0"

      # What host functions act on.
      @invocation : Invocation?
      @call : Awsm::Component::DirectFunction
      @expired : Awsm::Component::DirectFunction?

      def initialize(component : Awsm::Component::CompiledComponent, limits : Limits)
        @store = Awsm::Component::Store.new(Awsm::Runtime::ExecutionLimits.new(
          max_instructions: limits.instructions, max_memory_pages: limits.memory_pages, max_total_memory: limits.memory_pages * 65_536,
        ))
        # Standard libraries want some of WASI, even if it isn't used. There are no files, no network, and
        # no environment.
        @store.attach(Awsm::WASI::Host.new(Awsm::WASI::Config.new))
        instance = linker.instantiate(@store, component)
        @call = instance.direct("#{INTERFACE % "object"}#call")
        name = "#{INTERFACE % "expiry"}#expired"
        @expired = instance.direct(name) if instance.func?(name)
      end

      def expires? : Bool
        !@expired.nil?
      end

      def close : Nil
        @store.close
      end

      # Runs a method. Raises `Failure` if the instance is of no more use, and `ClientError` if the
      # arguments or the answer can't be passed on.
      def call(invocation : Invocation, method : String, arguments : Hash(String, Value)) : Value | Refusal
        run(invocation, @call) do |call|
          call.push(method)
          Values.push(call, arguments)
          result = call.run
          next refusal(call, result + 8) unless call.load(UInt8, result) == 0
          Values.read_answer(call, result + 8)
        end
      end

      # Has the class deal with something that expires.
      def expired(invocation : Invocation, path : String) : Refusal?
        run(invocation, @expired.not_nil!) do |call|
          call.push(path)
          result = call.run
          refusal(call, result + 4) unless call.load(UInt8, result) == 0
        end
      end

      private def refusal(call : Awsm::Component::DirectCall, address : UInt64) : Refusal
        Refusal.new(call.load_string(address), call.load_string(address + 8))
      end

      private def run(invocation : Invocation, function : Awsm::Component::DirectFunction, & : Awsm::Component::DirectCall -> T) : T forall T
        @invocation = invocation
        function.call { |call| yield call }
      rescue ex : ClientError
        raise ex
      rescue ex
        raise Failure.new((ex.cause || ex).message || ex.class.name, ex)
      ensure
        @invocation = nil
      end

      # --- Host functions ---

      private def linker : Awsm::Component::Linker
        linker = Awsm::Component::Linker.new
        Awsm::WASI::Preview2.link(linker)
        forbid_waiting(linker)
        linker.interface(INTERFACE % "types") { }
        linker.interface(INTERFACE % "context") do |context|
          context.func("now") { current.now.to_unix_ms }
          context.func("random-id") { current.random_id }
        end
        linker.interface(INTERFACE % "tree") { |tree| define_tree(tree) }
        linker
      end

      # A call holds up everybody else who uses the slot.
      private def forbid_waiting(linker : Awsm::Component::Linker) : Nil
        linker.interface("wasi:io/poll@#{Awsm::WASI::Preview2::VERSION}") do |poll|
          {"poll", "[method]pollable.block"}.each do |name|
            poll.func(name) { raise Invocation::LimitError.new("objects can't wait") }
          end
        end
      end

      private def define_tree(tree : Awsm::Component::Linker::Interface) : Nil
        tree.func("get") { |_, args| answer(&.get(path(args))) }
        tree.func("exists") { |_, args| answer(&.exists(path(args))) }
        tree.func("children") { |_, args| answer(&.children(path(args))) }
        tree.func("ttl") { |_, args| answer(&.ttl(path(args))) }
        tree.func("set") { |_, args| answer(&.set(path(args), Values.from(args[1]), duration(args[2]))) }
        tree.func("add") { |_, args| answer(&.add(path(args), args[1].as(Int64))) }
        tree.func("delete") { |_, args| answer(&.delete(path(args))) }
        tree.func("expire") { |_, args| answer(&.expire(path(args), duration(args[1]))) }
      end

      private def path(args : Array(Awsm::Component::Value)) : String
        args[0].as(String)
      end

      private def duration(value : Awsm::Component::Value) : Int64?
        value.as(Awsm::Component::Values::Option).value.as(Int64?)
      end

      private def current : Invocation
        @invocation || raise Failure.new("the tree is only there during a call")
      end

      private def answer(& : Invocation -> Awsm::Component::Value) : Awsm::Component::Value
        invocation = current
        invocation.answer { yield invocation }
      end
    end
  end
end
