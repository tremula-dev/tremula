require "../commands/dispatcher"
require "tremula/types"
require "./settings"
require "./slot"
require "tremula/cluster/write_id"

module Tremula
  module Cluster
    # A write to one slot that waits for its answer.
    # Uses a lock-free atomic state machine instead of a per-write mutex.
    class PendingWrite
      private STATE_IDLE          = 0_u8
      private STATE_SETTING_REPLY = 1_u8
      private STATE_WAITING       = 2_u8
      private STATE_DONE          = 3_u8

      getter slot : Slot
      getter request : Wire::Request
      getter consistency : Consistency
      getter id : WriteId
      @started = Cluster.clock
      @won = Atomic(Bool).new(false)
      @state = Atomic(UInt8).new(STATE_IDLE)
      @response : Commands::Response = nil
      @reply : (Commands::Response -> Nil)?

      # `ids` is where the id comes from, if the client didn't provide it.
      def initialize(@slot : Slot, @request : Wire::Request, @consistency : Consistency, @id : WriteId, @ids : WriteIds?)
      end

      # How many milliseconds are left of `span`.
      def left(span : Time::Span) : Int64
        @started + span.total_milliseconds.to_i64 - Cluster.clock
      end

      # The client has its answer.
      def answered : Nil
        @ids.try(&.answered(@id))
      end

      # Only the first answer counts.
      def answer(response : Commands::Response) : Nil
        return if @won.swap(true, :acquire_release)
        @response = response
        loop do
          cur = @state.get(:acquire)
          if cur == STATE_IDLE
            _, ok = @state.compare_and_set(STATE_IDLE, STATE_DONE, :release, :relaxed)
            if ok
              answered
              return
            end
          elsif cur == STATE_WAITING
            _, ok = @state.compare_and_set(STATE_WAITING, STATE_DONE, :acquire_release, :relaxed)
            if ok
              reply = @reply
              answered
              reply.try(&.call(response))
              return
            end
          else
            # `when_answered` is storing `@reply`; wait for it to publish STATE_WAITING.
            Intrinsics.pause
          end
        end
      end

      # Calls the block with the answer once it is there. The block must not wait.
      def when_answered(&reply : Commands::Response -> Nil) : Nil
        loop do
          cur = @state.get(:acquire)
          if cur == STATE_DONE
            reply.call(@response)
            return
          end
          _, ok = @state.compare_and_set(STATE_IDLE, STATE_SETTING_REPLY, :acquire, :relaxed)
          if ok
            @reply = reply
            @state.set(STATE_WAITING, :release)
            return
          end
        end
      end
    end

    # Writes of one client to the same slot that wait for the same earlier request. They are carried out
    # in this order, but wait together until they are safe. Otherwise, each would take as long as an
    # upload to the object store.
    class WriteGroup
      MAX_WRITES = 1024
      MAX_BYTES  = 1024 * 1024

      getter writes = Array(PendingWrite).new
      @bytes = 0_i64

      # Returns false if the write has to go into another group.
      def add?(write : PendingWrite) : Bool
        bytes = ValueHelpers.estimate_bytes(write.request.value) + (write.request.path.try(&.bytesize) || 0)
        if first = @writes.first?
          return false if first.consistency != write.consistency || @writes.size >= MAX_WRITES || @bytes + bytes > MAX_BYTES
        end
        @writes << write
        @bytes += bytes
        true
      end
    end
  end
end
