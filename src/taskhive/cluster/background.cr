{% if flag?(:execution_context) %}
  require "fiber/execution_context"
{% end %}

module TaskHive
  module Cluster
    # Where fibers run that a node starts for itself.
    module Background
      {% if flag?(:execution_context) %}
        # Access to files blocks the thread, so there have to be some more.
        THREADS = 4

        class_getter context : Fiber::ExecutionContext::Parallel do
          Fiber::ExecutionContext::Parallel.new("taskhive-background", maximum: THREADS)
        end
      {% end %}

      # Runs the block in a fiber on the threads for work that nobody waits for directly, no
      # matter who starts it.
      def self.start(name : String? = nil, &block : -> Nil) : Nil
        work = block
        {% if flag?(:execution_context) %}
          context.spawn(name: name) { work.call }
        {% else %}
          spawn(name: name) { work.call }
        {% end %}
      end

      # A thread of its own for what must not be held up by other work. Fibers that are
      # started by its fibers stay on it.
      class Lane
        {% if flag?(:execution_context) %}
          @context : Fiber::ExecutionContext::Concurrent

          def initialize(name : String)
            @context = Fiber::ExecutionContext::Concurrent.new(name)
          end

          def start(name : String? = nil, &block : -> Nil) : Nil
            @context.spawn(name: name) { block.call }
          end
        {% else %}
          def initialize(name : String)
          end

          def start(name : String? = nil, &block : -> Nil) : Nil
            spawn(name: name) { block.call }
          end
        {% end %}
      end
    end
  end
end
