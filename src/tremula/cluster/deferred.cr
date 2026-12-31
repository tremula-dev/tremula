require "sync"
require "../commands/dispatcher"
require "./write_group"

module Tremula
  module Cluster
    # The response to a request that has to wait for something before the reply.
    class Deferred
      # The block starts the waiting, and must not wait itself. It gets what to call with
      # the response.
      def initialize(&@start : (Commands::Response -> Nil) -> Nil)
      end

      # The response is what the block returns, which may take its time.
      def self.blocking(&block : -> Commands::Response) : Deferred
        new do |reply|
          spawn { reply.call(Deferred.guard { block.call }) }
          nil
        end
      end

      def self.guard(& : -> Commands::Response) : Commands::Response
        yield
      rescue ex : ClientError
        ex
      rescue ex
        ClientError.new("ERR", ex.message || ex.class.name)
      end

      # Calls the block with the response once it is there. The block must not wait.
      def start(&reply : Commands::Response -> Nil) : Nil
        @start.call(reply)
      end

      # Waits for the response.
      def resolve : Commands::Response
        done = Channel(Commands::Response).new(1)
        start { |response| done.send(response) }
        done.receive
      end
    end

    # The requests of one client connection that are still waiting to be carried out.
    # Those for the same slot are carried out in the order they arrived.
    class Session
      # With more than this, the connection isn't read from until there are fewer.
      MAX_WAITING = 1024

      @mutex = Sync::Mutex.new
      # Closed when the last request for the slot is done.
      @tails = Hash(Int32, Channel(Nil)).new
      @waiting = Atomic(Int32).new(0)
      # Closed when the last request about plugins is done.
      @plugin_tail : Channel(Nil)?
      # The last thing that waits for a slot, if that is a group which can still get more writes.
      @groups = Hash(Int32, WriteGroup).new
      # Whether there are replies to writes that may not be in the journal of this node yet
      # (`Node#commit_journal`).
      property? unsaved = false

      def waiting? : Bool
        @waiting.get > 0
      end

      def waiting?(slot : Int32) : Bool
        waiting? && @mutex.synchronize { @tails.has_key?(slot) }
      end

      # Runs the block once all earlier requests for the slot are done. Its place in the
      # queue is taken now, but the result has to be started.
      def enqueue(slot : Int32, &work : -> Commands::Response) : Deferred
        done = Channel(Nil).new
        previous = @mutex.synchronize do
          @groups.delete(slot)
          tail = @tails[slot]?
          @tails[slot] = done
          @waiting.add(1)
          tail
        end
        Deferred.blocking do
          previous.try(&.receive?)
          begin
            work.call
          ensure
            @mutex.synchronize do
              @tails.delete(slot) if @tails[slot]?.same?(done)
              @waiting.sub(1)
            end
            done.close
          end
        end
      end

      # Runs the block once all earlier requests about plugins are done. Each may depend on those before it, and take a
      # while, but nothing else waits for them.
      def enqueue_plugin(&work : -> Commands::Response) : Deferred
        done = Channel(Nil).new
        previous = @mutex.synchronize do
          tail = @plugin_tail
          @plugin_tail = done
          tail
        end
        Deferred.blocking do
          previous.try(&.receive?)
          begin
            work.call
          ensure
            done.close
          end
        end
      end

      # Like `enqueue`, but all writes that arrive until it is their turn are carried out together.
      # The block has to answer each of them.
      def enqueue_write(write : PendingWrite, &work : WriteGroup -> Nil) : Deferred
        slot = write.slot.id
        @mutex.synchronize do
          @waiting.add(1)
          unless @groups[slot]?.try(&.add?(write))
            group = WriteGroup.new
            group.add?(write)
            previous, done = @tails[slot]?, Channel(Nil).new
            @tails[slot] = done
            @groups[slot] = group
            spawn { run_group(slot, group, previous, done, work) }
          end
        end
        Deferred.new { |reply| write.when_answered(&reply) }
      end

      private def run_group(slot : Int32, group : WriteGroup, previous : Channel(Nil)?, done : Channel(Nil), work : WriteGroup -> Nil) : Nil
        previous.try(&.receive?)
        @mutex.synchronize { @groups.delete(slot) if @groups[slot]?.same?(group) }
        begin
          work.call(group)
        rescue ex
          error = ex.as?(ClientError) || ClientError.new("ERR", ex.message || ex.class.name)
          group.writes.each(&.answer(error))
        ensure
          @mutex.synchronize do
            @tails.delete(slot) if @tails[slot]?.same?(done)
            @waiting.sub(group.writes.size)
          end
          done.close
        end
      end

      def wait_for_room : Nil
        while @waiting.get >= MAX_WAITING
          sleep 1.millisecond
        end
      end

      # Waits until nothing is waiting any more.
      def settle : Nil
        while waiting?
          @mutex.synchronize { @tails.first_value? }.try(&.receive?)
        end
      end
    end
  end
end
