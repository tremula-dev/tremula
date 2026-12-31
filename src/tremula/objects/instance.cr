require "awsm-component-runtime"
require "awsm-wasi"
require "./invocation"
require "./values"

module Tremula
  module Objects
    # A class did something that ends its instance: a trap, or more than it is allowed to do.
    class Failure < Exception
    end

    # What a method or a gate returned instead of an answer.
    record Refusal, code : String, message : String

    # What a gate has to know about a change, and about something that somebody wants to do. See
    # `wit/object.wit`.
    record ChangeOf, name : String, operation : String, paths : Array(String)
    record AccessTo, name : String, operation : String, writes : Bool, path : String

    # A running copy of a component, for one call at a time. It costs a lot more to make one than to call
    # it, so they are used again.
    class Instance
      INTERFACE = "tremula:object/%s@0.1.0"

      # Larger ones aren't kept for the next call.
      MAX_KEPT_BUFFER = 256 * 1024
      @buffer = IO::Memory.new

      # What host functions act on.
      @invocation : Invocation?
      # These are nil if the component doesn't have them.
      @call : Awsm::Component::DirectFunction?
      @expired : Awsm::Component::DirectFunction?
      @check_change : Awsm::Component::DirectFunction?
      @authorize : Awsm::Component::DirectFunction?

      # Raises `Failure` if the component doesn't like its `settings`.
      def initialize(component : Awsm::Component::CompiledComponent, limits : Limits, settings : Bytes? = nil)
        @store = Awsm::Component::Store.new(Awsm::Runtime::ExecutionLimits.new(
          max_instructions: limits.instructions, max_memory_pages: limits.memory_pages, max_total_memory: limits.memory_pages * 65_536,
        ))
        # Standard libraries want some of WASI, even if it isn't used. There are no files, no network, and
        # no environment.
        @store.attach(Awsm::WASI::Host.new(Awsm::WASI::Config.new))
        instance = linker.instantiate(@store, component)
        @call = function(instance, "object", "call")
        @expired = function(instance, "expiry", "expired")
        @check_change = function(instance, "change-gate", "check-change")
        @authorize = function(instance, "access-gate", "authorize")
        configure(function(instance, "setup", "configure"), settings)
      end

      private def function(instance : Awsm::Component::Instance, interface : String, name : String) : Awsm::Component::DirectFunction?
        path = "#{INTERFACE % interface}##{name}"
        instance.direct(path) if instance.func?(path)
      end

      private def configure(function : Awsm::Component::DirectFunction?, settings : Bytes?) : Nil
        unless function
          raise Failure.new("it takes no settings") if settings
          return
        end
        problem = begin
          function.call do |call|
            call.push(settings || Bytes.empty)
            call.run
            call.result.payload.read(String) if call.result.case_index == 1
          end
        rescue ex
          (ex.cause || ex).message
        end
        return unless problem
        close
        raise Failure.new("its settings are wrong: #{problem}")
      end

      def methods? : Bool
        !@call.nil?
      end

      def expires? : Bool
        !@expired.nil?
      end

      def checks? : Bool
        !@check_change.nil?
      end

      def authorizes? : Bool
        !@authorize.nil?
      end

      def close : Nil
        @store.close
      end

      # Runs a method. Raises `Failure` if the instance is of no more use, and `ClientError` if the
      # arguments or the answer can't be passed on.
      def call(invocation : Invocation, method : String, arguments : Hash(String, Value)) : Value | Refusal
        run(invocation, @call.not_nil!) do |call|
          call.push(method)
          call.push { |fields| Values.write_fields(fields, arguments) }
          call.run
          refusal(call.result) || Values.read_answer(call.result.payload, invocation)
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

      # Has a gate decide about a change.
      def check(invocation : Invocation, change : ChangeOf) : Refusal?
        run(invocation, @check_change.not_nil!) do |call|
          call.push do |record|
            record[0].write(change.name)
            record[1].write(change.operation)
            paths = record[2]
            paths.allocate(change.paths.size)
            change.paths.each_with_index { |path, i| paths[i].write(path) }
          end
          call.run
          refusal(call.result)
        end
      end

      # Has a gate decide whether somebody may do something.
      def authorize(invocation : Invocation, access : AccessTo) : Refusal?
        run(invocation, @authorize.not_nil!) do |call|
          call.push do |record|
            record[0].write(access.name)
            record[1].write(access.operation)
            record[2].write(access.writes)
            record[3].write(access.path)
          end
          call.run
          refusal(call.result)
        end
      end

      private def refusal(result : Awsm::Component::DirectValue) : Refusal?
        return if result.case_index == 0
        error = result.payload
        Refusal.new(error[0].read_text { |text| paid(text) }, error[1].read_text { |text| paid(text) })
      end

      # A copy of text of the guest, which can be long.
      private def paid(text : Bytes, units : Int32 = 1) : String
        current.pay(text.size.to_i64 * units)
        String.new(text)
      end

      private def run(invocation : Invocation, function : Awsm::Component::DirectFunction, & : Awsm::Component::DirectCall -> T) : T forall T
        @invocation = invocation
        invocation.buffer = @buffer
        function.call { |call| invocation.working(Awsm::Runtime::Meter.current?.not_nil!) { yield call } }
      rescue ex : ClientError
        raise ex
      rescue ex
        raise Failure.new((ex.cause || ex).message || ex.class.name, ex)
      ensure
        @invocation = nil
        @buffer = IO::Memory.new if @buffer.bytesize > MAX_KEPT_BUFFER
      end

      # --- Host functions ---

      private def linker : Awsm::Component::Linker
        linker = Awsm::Component::Linker.new
        Awsm::WASI::Preview2.link(linker)
        forbid_waiting(linker)
        charge_for(linker)
        linker.interface(INTERFACE % "types") { }
        linker.interface(INTERFACE % "context") do |context|
          context.direct_func("now") { |call| call.result.write(current.now.to_unix_ms) }
          context.direct_func("random-id") { |call| call.result.write(current.random_id) }
          context.direct_func("identity") { |call| current.identity(call.result) }
          context.direct_func("token-name") do |call|
            if name = current.caller.token
              call.result.write_case(1, name.scrub)
            else
              call.result.write_case(0)
            end
          end
        end
        linker.interface(INTERFACE % "tree") { |tree| define_tree(tree) }
        linker.interface(INTERFACE % "before") { |before| define_before(before) }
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

      # What standard libraries use can take a lot longer than calling it, too.
      private def charge_for(linker : Awsm::Component::Linker) : Nil
        linker.root.items.each do |name, interface|
          next unless name.starts_with?("wasi:") && interface.is_a?(Awsm::Component::Linker::Interface)
          interface.items.transform_values! do |function|
            next function unless function.is_a?(Awsm::Component::HostFunction)
            Awsm::Component::HostFunction.new(function.name, function.type) do |caller, arguments|
              Awsm::Runtime::Meter.current?.try(&.pay((Work::WASI + Work.of_random(function.name, arguments)).to_u64))
              function.invoke(caller, arguments).first?
            end
          end
        end
      end

      private def define_before(before : Awsm::Component::Linker::Interface) : Nil
        before.direct_func("accepted") { |call| call.result.write(current.accepted_before?) }
        {% for name in %w[get exists children kind size ttl details] %}
          define_reading(before, {{ name }}) { |call, path| current.before { current.{{ name.id }}(path, call.result) } }
        {% end %}
      end

      private def define_tree(tree : Awsm::Component::Linker::Interface) : Nil
        {% for name in %w[get exists children kind size ttl details] %}
          define_reading(tree, {{ name }}) { |call, path| current.{{ name.id }}(path, call.result) }
        {% end %}
        define(tree, "set", text: 1) do |call, path|
          current.set(path, duration(call[2]), call.result) { Values.read(call[1], current) }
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

      # The same for one that only reads. It gets nil for the object itself.
      private def define_reading(tree : Awsm::Component::Linker::Interface, name : String, &block : Awsm::Component::DirectHostCall, DottedPath? ->) : Nil
        tree.direct_func(name) do |call|
          answering(call) do
            # This refers to the guest's memory, but is used before the guest gets anything.
            path = call[0].read_text { |text| current.path_within(text) }
            block.call(call, path)
          end
        end
      end

      # Defines a function whose first parameter is a path. What the guest did wrong becomes the result.
      # The parameter `text` is a value that isn't read if anything else is wrong. The runtime has checked its text by then.
      private def define(tree : Awsm::Component::Linker::Interface, name : String, text : Int32? = nil, &block : Awsm::Component::DirectHostCall, String ->) : Nil
        tree.direct_func(name) do |call|
          answering(call) do
            current.check_writable
            block.call(call, call[0].read_text { |path| paid(path, Work::PATH) })
          rescue ex : ClientError
            text.try { |index| Values.pay_for_text(call[index], current) }
            raise ex
          end
        end
      end

      private def answering(call : Awsm::Component::DirectHostCall, & : ->) : Nil
        current.pay(Work::CALL)
        yield
      rescue ex : ClientError
        current.pay(Work::ERROR)
        call.result.write_case(1)
        error = call.result.payload
        current.pay(ex.detail.bytesize // Work::BYTES)
        error[0].write(ex.code.downcase)
        error[1].write(ex.detail)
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
