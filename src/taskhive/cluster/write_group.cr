require "../commands/dispatcher"
require "../types"
require "./settings"
require "./slot"
require "./write_id"

module TaskHive
  module Cluster
    # A write to one slot that waits for its answer.
    class PendingWrite
      getter slot : Slot
      getter request : Wire::Request
      getter consistency : Consistency
      getter id : WriteId
      @started = Cluster.clock
      @mutex = Mutex.new
      @answered = false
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
        reply = @mutex.synchronize do
          return if @answered
          @answered = true
          @response = response
          @reply
        end
        answered
        reply.try(&.call(response))
      end

      # Calls the block with the answer once it is there. The block must not wait.
      def when_answered(&reply : Commands::Response -> Nil) : Nil
        there = @mutex.synchronize do
          @reply = reply
          @answered
        end
        reply.call(@response) if there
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
