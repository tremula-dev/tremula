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
          call.push { |fields| Values.write_fields(fields, arguments) }
          call.run
          refusal(call.result) || Values.read_answer(call.result.payload)
        end
      end

      # Has the class deal with something that expires.
      def expired(invocation : Invocation, path : String) : Refusal?
        run(invocation, @expired.not_nil!) do |call|
          call.push(path)
          call.run
          refusal(call.result)
        end
      end

      private def refusal(result : Awsm::Component::DirectValue) : Refusal?
        return if result.case_index == 0
        error = result.payload
        Refusal.new(error[0].read(String), error[1].read(String))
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
          context.direct_func("now") { |call| call.result.write(current.now.to_unix_ms) }
          context.direct_func("random-id") { |call| call.result.write(current.random_id) }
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
        define(tree, "get") { |call, path| current.get(path, call.result) }
        define(tree, "exists") { |call, path| current.exists(path, call.result) }
        define(tree, "children") { |call, path| current.children(path, call.result) }
        define(tree, "ttl") { |call, path| current.ttl(path, call.result) }
        define(tree, "set") do |call, path|
          value, ttl_ms = Values.read(call[1]), duration(call[2])
          current.set(path, value, ttl_ms, call.result)
        end
        define(tree, "add") do |call, path|
          delta = call[1].read(Int64)
          current.add(path, delta, call.result)
        end
        define(tree, "delete") { |call, path| current.delete(path, call.result) }
        define(tree, "expire") do |call, path|
          ttl_ms = duration(call[1])
          current.expire(path, ttl_ms, call.result)
        end
      end

      # Defines a function whose first parameter is a path. What the guest did wrong becomes the result.
      private def define(tree : Awsm::Component::Linker::Interface, name : String, &block : Awsm::Component::DirectHostCall, String ->) : Nil
        tree.direct_func(name) do |call|
          current.check_time
          block.call(call, call[0].read(String))
        rescue ex : ClientError
          call.result.write_case(1)
          error = call.result.payload
          error[0].write(ex.code.downcase)
          error[1].write(ex.detail)
        end
      end

      private def duration(value : Awsm::Component::DirectValue) : Int64?
        value.payload?.try(&.read(Int64))
      end

      private def current : Invocation
        @invocation || raise Failure.new("the tree is only there during a call")
      end
    end
  end
end
