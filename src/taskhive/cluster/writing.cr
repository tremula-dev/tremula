require "./node"
require "./scatter"

module TaskHive
  module Cluster
    # Writes. They aren't turned down because of the state of the cluster: a write waits
    # until its slot has a primary, and until it is as safe as the client wants.
    #
    # What makes that possible are the ids of writes. If a node fails while it handles a
    # write, nobody can tell whether the write took effect. The write is then sent to the next
    # primary, which knows from the id if it has it already.
    class Node
      # With this many writes waiting for a primary, no more are read from the clients.
      MAX_HELD = 100_000

      # A write to one slot.
      private class PendingWrite
        getter slot : Slot
        getter request : Wire::Request
        getter consistency : Consistency
        getter id : WriteId

        # `ids` is where the id comes from, if the client didn't provide it.
        def initialize(@slot : Slot, @request : Wire::Request, @consistency : Consistency, @id : WriteId, @ids : WriteIds?)
        end

        # The client has its answer.
        def answered : Nil
          @ids.try(&.answered(@id))
        end
      end

      @held = Atomic(Int32).new(0)

      # How many writes are waiting for a primary.
      def held_writes : Int32
        @held.get
      end

      # --- Single slots ---

      private def write_to_slot(request : Wire::Request, slot : Slot, forwarded : Bool, session : Session) : Commands::Response | Deferred
        request, id = WriteId.extract(request)
        consistency = consistency(request, true)
        return write_for_peer(request, slot, id, consistency) if forwarded

        if session.waiting?(slot.id) || !slot.writable?
          write = pending_write(slot, request, consistency, id)
          wait_for_room(session)
          return session.enqueue(slot.id) { hold(write) }
        end

        # There is nothing to repeat if the first answer is final.
        if id.nil? && consistency.eventual?
          outcome = write_here(slot, request, nil)
          return applied(outcome, session) if outcome.accepted
        end
        write = pending_write(slot, request, consistency, id)
        begin
          outcome = write_here(slot, request, write.id)
        rescue ex
          write.answered
          raise ex
        end
        return session.enqueue(slot.id) { hold(write) } unless outcome.accepted
        response = outcome.response
        if response.is_a?(ClientError) || consistency.eventual?
          write.answered
          return applied(outcome, session)
        end

        Deferred.new do |reply|
          when_safe(slot, outcome, consistency) do |safe|
            if safe
              write.answered
              reply.call(applied(outcome, session))
            else
              # The slot is still locked, so that writes that arrive later queue behind this one.
              session.enqueue(slot.id) { hold(write) }.start(&reply)
            end
          end
        end
      end

      # The response to a write, which has to be in the journal of this node before the client gets
      # it. That goes for writes that replicas have confirmed, too: after a crash of all nodes, this
      # one may be the first that is back, and doesn't wait for the others.
      private def applied(outcome : Slot::Outcome, session : Session) : Commands::Response
        session.unsaved = true if outcome.changed && @disk
        outcome.response
      end

      private def pending_write(slot : Slot, request : Wire::Request, consistency : Consistency, id : WriteId?) : PendingWrite
        return PendingWrite.new(slot, request, consistency, id, nil) if id
        ids = @write_ids[slot.id]
        PendingWrite.new(slot, request, consistency, ids.take, ids)
      end

      # Another node takes care of the write, and will ask again.
      private def write_for_peer(request : Wire::Request, slot : Slot, id : WriteId?, consistency : Consistency) : Commands::Response | Deferred
        outcome = write_here(slot, request, id)
        raise try_again(slot) unless outcome.accepted
        response = outcome.response
        if response.is_a?(ClientError) || consistency.eventual?
          journaled
          return response
        end
        Deferred.blocking do
          raise try_again(slot) unless safe?(slot, outcome, consistency, @settings.request_timeout)
          journaled
          response
        end
      end

      # Tries until the write is done.
      private def hold(write : PendingWrite) : Commands::Response
        slot = write.slot
        attached = write.id.attach(write.request)
        attempt = 0
        @held.add(1)
        until @stopped
          outcome = write_here(slot, write.request, write.id)
          if outcome.accepted
            response = outcome.response
            if response.is_a?(ClientError) || write.consistency.eventual? || safe?(slot, outcome, write.consistency)
              journaled
              return response
            end
          else
            reached, response, _ = forward(slot, attached, true)
            return response if reached
          end
          await_change(Math.min(100, 2 << Math.min(attempt, 6)).milliseconds)
          attempt += 1
        end
        raise ClientError.new("TRYAGAIN", "This node is shutting down. The write may have been applied.")
      ensure
        @held.sub(1)
        write.answered
      end

      # Keeps the client from sending more than the node can hold.
      private def wait_for_room(session : Session) : Nil
        session.wait_for_room
        while @held.get >= MAX_HELD && !@stopped
          sleep 5.milliseconds
        end
      end

      private def write_here(slot : Slot, request : Wire::Request, id : WriteId?) : Slot::Outcome
        return Slot::REFUSED if !slot.writable? || (crowded? && !slot.written?(id))
        now = FastClock.now
        limited = @engine.budget.limit > 0 && Commands::Schema.grows?(request)
        # A write that has been applied needs no more room.
        return Slot::REFUSED if limited && !slot.written?(id) && !room?(now)
        outcome = slot.write(request, now, id)
        if outcome.changed
          wake_replicators
          flush_soon
        end
        @engine.trim_memory(now) if limited
        outcome
      end

      # Makes room for a write. Returns false if that isn't possible at the moment, because this
      # node may not be allowed to remove anything.
      private def room?(now : Time) : Bool
        certain = @council.certain?
        @engine.make_room(now)
        true
      rescue ex : OutOfMemoryError
        raise ex if certain && @council.certain?
        false
      end

      # Calls the block once the write is as safe as the client wants, or with false if this
      # node stops being the primary before that. The block must not wait.
      private def when_safe(slot : Slot, outcome : Slot::Outcome, consistency : Consistency, &done : Bool -> Nil) : Nil
        durable = consistency.durable?
        slot.when_confirmed(outcome.seq, outcome.term, durable, &done)
        signal(@flush_requests) if durable || slot.alone?
      end

      # Waits until the write is as safe as the client wants. Returns false if this node stops
      # being the primary before that, or if it takes longer than `patience`.
      private def safe?(slot : Slot, outcome : Slot::Outcome, consistency : Consistency, patience : Time::Span? = nil) : Bool
        done = Channel(Bool).new(1)
        when_safe(slot, outcome, consistency) { |confirmed| done.send(confirmed) }
        return done.receive unless patience
        select
        when confirmed = done.receive
          confirmed
        when timeout(patience)
          false
        end
      end

      # --- Children of a path above the ownership roots ---

      private def conditional?(request : Wire::Request) : Bool
        {"nx", "xx", "if_version"}.any? { |option| !request.opts.try(&.[option]?).in?(nil, false) }
      end

      # Writes the children of a map, with one request for each slot that has some of them.
      private def write_children(request : Wire::Request, path : String, children : Hash(String, Value), session : Session) : Commands::Response
        whole = request.opts.try(&.select("consistency", "write_id"))
        each = request.opts.try(&.reject("consistency", "write_id"))
        each = nil if each.try(&.empty?)
        writes = Hash(Int32, Array(Wire::Request)).new
        collect_children(request.op, path, children, each, writes)

        replies = writes.map do |id, ops|
          batch = Wire::Request.new("batch", nil, ops.map(&.to_value.as(Value)), whole)
          reply = begin
            write_to_slot(batch, @slots[id], false, session)
          rescue ex : ClientError
            ex
          end
          next reply unless reply.is_a?(Deferred)
          # All of them are on their way at the same time.
          result = Channel(Commands::Response).new(1)
          reply.start { |response| result.send(response) }
          result
        end
        responses = replies.map { |reply| reply.is_a?(Channel(Commands::Response)) ? reply.receive : reply.as(Commands::Response) }
        responses.find(&.is_a?(ClientError)) || true
      end

      private def collect_children(op : String, path : String, children : Hash(String, Value), opts : Hash(String, Value)?, writes : Hash(Int32, Array(Wire::Request))) : Nil
        children.each do |key, child|
          child_path = path.empty? || path == "." ? key : "#{path}.#{key}"
          if id = @engine.router.route(@engine.parse_path(child_path)).slot
            (writes[id] ||= Array(Wire::Request).new) << Wire::Request.new(op, child_path, child, opts)
          elsif child.is_a?(Hash(String, Value))
            collect_children(op, child_path, child, opts, writes)
          else
            raise InvalidPathError.new("#{op} can't use #{child_path.inspect}, which is above the ownership roots")
          end
        end
      end

      # --- All slots ---

      # Runs the write on every slot, wherever that is.
      private def scatter_write(request : Wire::Request) : Commands::Response
        request, id = WriteId.extract(request)
        consistency = consistency(request, true)
        # The slots don't know of each other's writes, so they can all have the same id.
        remaining = Hash(Int32, WriteId).new
        @slots.each { |slot| remaining[slot.id] = id || @write_ids[slot.id].take }
        own = id ? Hash(Int32, WriteId).new : remaining.dup
        parts = Array(Value).new
        attempt = 0

        until remaining.empty?
          raise ClientError.new("TRYAGAIN", "This node is shutting down. The write may have been applied to some slots.") if @stopped
          groups = remaining.group_by { |slot, _| @manifest.slots[slot].primary }
          results = Channel({Array(Int32), Commands::Response}).new(groups.size)
          groups.each { |node_id, ids| spawn { results.send(run_write_part(node_id, request, ids.to_h, consistency)) } }
          failure : ClientError? = nil
          groups.size.times do
            done, response = results.receive
            if response.is_a?(ClientError)
              failure = response
              next
            end
            remaining.reject!(done)
            parts << response unless done.empty?
          end
          raise failure if failure
          break if remaining.empty?
          await_change(Math.min(100, 2 << Math.min(attempt, 6)).milliseconds)
          attempt += 1
        end
        Scatter.combine(request, parts)
      ensure
        own.try(&.each { |slot, write_id| @write_ids[slot].answered(write_id) })
      end

      # Runs the write on some slots of one node. Returns those for which it is done, and the
      # combined response.
      private def run_write_part(node_id : String?, request : Wire::Request, ids : Hash(Int32, WriteId), consistency : Consistency) : {Array(Int32), Commands::Response}
        nothing = {Array(Int32).new, nil.as(Commands::Response)}
        return nothing unless node_id
        return write_part(request, ids, consistency) if node_id == @id

        node = @manifest.nodes[node_id]? || return nothing
        message = Wire::Request.new("cluster.scatter", value: request.to_value, opts: Hash(String, Value){
          "ids" => ids.map { |slot, id| ([slot.to_i64, id.to_value] of Value).as(Value) }, "epoch" => @epoch,
        })
        reply = ask(node, message).as(Hash(String, Value))
        ids.each_key { |id| @slots[id].written_elsewhere }
        {reply["slots"].as(Array(Value)).map(&.as(Int64).to_i32), reply["value"].as(Commands::Response)}
      rescue ex : ClientError
        {Array(Int32).new, (ex unless ex.code == "TRYAGAIN").as(Commands::Response)}
      rescue IO::Error
        suspect(node_id) if node_id
        {Array(Int32).new, nil.as(Commands::Response)}
      end

      private def write_part(request : Wire::Request, ids : Hash(Int32, WriteId), consistency : Consistency) : {Array(Int32), Commands::Response}
        now = FastClock.now
        applied = Array({Slot, Slot::Outcome}).new
        ids.each do |id, write_id|
          slot = @slots[id]
          outcome = slot.write(request, now, write_id, announce: false)
          next unless outcome.accepted
          response = outcome.response
          return {Array(Int32).new, response} if response.is_a?(ClientError)
          applied << {slot, outcome}
        end

        if applied.any? { |_, outcome| outcome.changed }
          wake_replicators
          flush_soon
          path = request.path || "."
          @broker.publish_mutation(path, request.op) if @broker.subscription_count > 0
        end
        unless consistency.eventual?
          deadline = Cluster.clock + @settings.request_timeout.total_milliseconds.to_i64
          applied.select! do |slot, outcome|
            safe?(slot, outcome, consistency, Math.max(1_i64, deadline - Cluster.clock).milliseconds)
          end
        end
        journaled
        return {Array(Int32).new, nil.as(Commands::Response)} if applied.empty?
        parts = applied.map { |_, outcome| outcome.response.as(Value) }
        {applied.map { |slot, _| slot.id }, Scatter.combine(request, parts).as(Commands::Response)}
      end
    end
  end
end
