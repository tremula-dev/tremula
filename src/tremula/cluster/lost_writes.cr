require "./node"
require "./salvage"

module Tremula
  module Cluster
    # Writes that only copies had which have been dropped since. That happens if a slot went on
    # without a node: the node can have accepted `eventual` writes shortly before it stopped, or
    # it had all copies of the slot, and couldn't reach the object store.
    #
    # Each node keeps such writes until the current primary of the slot has them.
    class Node
      # The largest message with such writes.
      MAX_SALVAGE_BYTES = 16_i64 * 1024 * 1024

      @lost = Array(LostWrites).new
      @lost_mutex = Sync::Mutex.new
      @lost_requests = Channel(Nil).new(1)
      @salvaged_writes = Atomic(Int64).new(0_i64)
      @conflicting_writes = Atomic(Int64).new(0_i64)
      @abandoned_writes = Atomic(Int64).new(0_i64)

      # How many writes this node made up for as a primary.
      def salvaged_writes : Int64
        @salvaged_writes.get
      end

      # How many of them came too late in part or as a whole, because something else had
      # replaced what they changed.
      def conflicting_writes : Int64
        @conflicting_writes.get
      end

      # How many writes were returned so late that nobody knows any more whether their clients have
      # repeated them, and that it would do harm to make twice. They were left out.
      def abandoned_writes : Int64
        @abandoned_writes.get
      end

      # Whether there are writes left that only this node has.
      def lost_writes? : Bool
        @lost_mutex.synchronize { !@lost.empty? }
      end

      # Called with a slot locked.
      private def keep_lost(lost : LostWrites) : Nil
        @lost_mutex.synchronize { @lost << lost }
        signal(@lost_requests)
      end

      private def return_lost_regularly : Nil
        await(@lost_requests, @settings.poll_interval)
        while lost_writes? && !@closed
          await_change(20.milliseconds) unless return_lost
        end
      end

      # Gives everything that was kept to the primaries. Returns whether that worked.
      private def return_lost : Bool
        waiting = @lost_mutex.synchronize { @lost.dup }
        waiting.each do |lost|
          next unless return_to_primary(lost)
          @lost_mutex.synchronize { @lost.reject!(&.same?(lost)) }
        end
        !lost_writes?
      end

      private def return_to_primary(lost : LostWrites) : Bool
        last = lost.last
        return true if send_lost(lost, last, Array(Entry).new)
        rest = lost.entries
        until rest.empty?
          size = 0_i64
          count = rest.index { |entry| (size += entry.bytes) > MAX_SALVAGE_BYTES } || rest.size
          part = rest[0, Math.max(1, count)]
          return false unless send_lost(lost, part.last, part)
          rest = rest[part.size..]
        end
        true
      rescue ex : IO::Error | ClientError
        Log.debug { "Returning writes to slot #{lost.slot}: #{ex.message}" }
        false
      end

      # Returns whether the primary has everything up to `last`, or everything in `entries`.
      private def send_lost(lost : LostWrites, last : Entry, entries : Array(Entry)) : Bool
        opts = Hash(String, Value){
          "slot" => lost.slot.to_i64, "term" => last.term, "seq" => last.seq, "seqs" => entries.map(&.seq.as(Value)), "confirmed" => lost.confirmed,
        }
        request = Wire::Request.new("replica.salvage", value: entries.map(&.to_value.as(Value)), opts: opts)
        primary = @manifest.slots[lost.slot].primary
        return receive_lost(request) if primary == @id
        node = @manifest.nodes[primary]? if primary
        raise try_again(@slots[lost.slot]) if node.nil?
        ask(node, request) == true
      end

      private def receive_lost(request : Wire::Request) : Bool
        opts = request.opts.not_nil!
        slot = @slots[opts["slot"].as(Int64)]
        values = request.value.as(Array(Value))
        if values.empty?
          term, seq = slot.term, opts["seq"].as(Int64)
          known = slot.holds?(opts["term"].as(Int64), seq)
          raise try_again(slot) if known.nil?
          # The primary may be the only one that has it, apart from the sender.
          raise try_again(slot) if known && !safe?(slot, Slot::Outcome.new(true, nil, Math.min(seq, slot.log.last_seq), term), Consistency::Replicated, @settings.request_timeout)
          journaled
          return known
        end
        entries = values.zip(opts["seqs"].as(Array(Value))).map { |value, number| Entry.from_value(number.as(Int64), value) }
        now = FastClock.now
        result = slot.salvage(entries, now, opts["confirmed"].as(Int64))
        raise try_again(slot) unless result.outcome.accepted
        if result.applied > 0
          wake_replicators
          flush_soon
          @engine.trim_memory(now) if @engine.budget.limit > 0
          @salvaged_writes.add(result.applied.to_i64)
          @conflicting_writes.add(result.conflicts.to_i64)
          @abandoned_writes.add(result.abandoned.to_i64)
          Log.error { "#{result.abandoned} writes to slot #{slot.id} came back too late to know whether they were repeated. They are left out" } if result.abandoned > 0
          Log.warn { "Slot #{slot.id} went on without #{result.applied} writes, which are made up for now. #{result.conflicts} of them came before changes that replaced what they did" }
        end
        # The sender forgets them.
        raise try_again(slot) unless safe?(slot, result.outcome, Consistency::Replicated, @settings.request_timeout)
        journaled
        true
      end
    end
  end
end
