require "./node"
require "./scatter"
require "./write_group"

module Tremula
  module Cluster
    # Writes. They aren't turned down because of a failure that the cluster can deal with: a write
    # waits until its slot has a primary, and until it is as safe as the client wants. It only fails
    # if that needs the object store, and that can't be reached, or if it takes too long.
    #
    # What makes that possible are the ids of writes. If a node fails while it handles a
    # write, nobody can tell whether the write took effect. The write is then sent to the next
    # primary, which knows from the id if it has it already.
    class Node
      # With this many writes waiting for a primary, no more are read from the clients.
      MAX_HELD = 100_000

      @held = Atomic(Int32).new(0)

      # How many writes are waiting for a primary.
      def held_writes : Int32
        @held.get
      end

      # --- Single slots ---

      private def write_to_slot(request : Wire::Request, slot : Slot, forwarded : Bool, session : Session) : Commands::Response | Deferred
        request, id = WriteId.extract(BinaryPath.portable(request))
        consistency = consistency(request, true)
        return write_for_peer(request, slot, id, consistency) if forwarded

        if session.waiting?(slot.id) || !slot.writable?
          write = pending_write(slot, request, consistency, id)
          wait_for_room(session)
          return session.enqueue_write(write) { |group| hold(group) }
        end

        # There is nothing to repeat if the first answer is final.
        if id.nil? && consistency.eventual?
          outcome = write_here(slot, request, nil, consistency)
          return applied(outcome, session) if outcome.accepted
        end
        write = pending_write(slot, request, consistency, id)
        begin
          outcome = write_here(slot, request, write.id, consistency)
        rescue ex
          write.answered
          raise ex
        end
        return session.enqueue_write(write) { |group| hold(group) } unless outcome.accepted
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
              session.enqueue_write(write) { |group| hold(group) }.start(&reply)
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
        outcome = write_here(slot, request, id, consistency)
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

      # Tries until all writes are done, or can't be. They are carried out in their order, even if some
      # have to be repeated.
      private def hold(group : WriteGroup) : Nil
        writes = Deque.new(group.writes)
        slot, consistency = writes.first.slot, writes.first.consistency
        attempt = 0
        @held.add(writes.size)
        until writes.empty?
          if @stopped
            answer_next(writes, ClientError.new("TRYAGAIN", "This node is shutting down. The write may have been applied."))
            next
          end
          applied, responses = carry_out(slot, writes, consistency)
          responses.each { |response| answer_next(writes, response) }
          next attempt = 0 unless responses.empty?

          write = writes.first
          # Without the object store, nobody can take over, either. A primary that doesn't respond for a
          # moment is no reason to give up, though.
          if store_gone? && (applied || write.left(@settings.store_timeout) <= 0)
            next answer_next(writes, no_store(applied: true))
          end
          next answer_next(writes, too_late) if write.left(@settings.write_timeout) <= 0
          await_change(Math.min(100, 2 << Math.min(attempt, 6)).milliseconds)
          attempt += 1
        end
      ensure
        @held.sub(writes.size) if writes
      end

      private def answer_next(writes : Deque(PendingWrite), response : Commands::Response) : Nil
        writes.shift.answer(response)
        @held.sub(1)
      end

      # Tries once to carry out the writes, here or on the primary. Returns whether this node has applied
      # any, and the responses to the first ones, as far as they are final.
      private def carry_out(slot : Slot, writes : Deque(PendingWrite), consistency : Consistency) : {Bool, Array(Commands::Response)}
        outcomes = apply_in_order(slot, writes.map { |write| {write.request, write.id} }, consistency)
        unless outcomes.empty?
          return {true, confirmed(slot, outcomes, consistency, Math.max(1_i64, writes.first.left(@settings.write_timeout)).milliseconds)}
        end
        if writes.size == 1
          reached, response, _ = forward(slot, writes.first.id.attach(writes.first.request), true)
          return {false, reached ? [response] of Commands::Response : Array(Commands::Response).new}
        end
        {false, forward_group(slot, writes, consistency)}
      end

      # Applies as many of the writes as possible.
      #
      # It stops after one that leaves no record, because it changed nothing. If the reply gets lost, that one
      # is carried out again, and must not see the effects of later ones then: a `del` of something
      # that didn't exist would remove what was written after it.
      private def apply_in_order(slot : Slot, writes : Enumerable({Wire::Request, WriteId}), consistency : Consistency) : Array(Slot::Outcome)
        outcomes = Array(Slot::Outcome).new
        writes.each do |request, id|
          outcome = begin
            write_here(slot, request, id, consistency)
          rescue ex : ClientError
            Slot::Outcome.new(true, ex)
          end
          break unless outcome.accepted
          outcomes << outcome
          break unless slot.written?(id)
        end
        outcomes
      end

      # Waits until writes are as safe as the client wants, and returns the responses to those that are.
      private def confirmed(slot : Slot, outcomes : Array(Slot::Outcome), consistency : Consistency, patience : Time::Span) : Array(Commands::Response)
        deadline = Cluster.clock + patience.total_milliseconds.to_i64
        safe = outcomes.take_while do |outcome|
          next true if outcome.response.is_a?(ClientError) || consistency.eventual?
          safe?(slot, outcome, consistency, Math.max(1_i64, deadline - Cluster.clock).milliseconds)
        end
        journaled
        safe.map(&.response)
      end

      # Has the primary carry out several writes. Returns the responses to the first ones.
      private def forward_group(slot : Slot, writes : Deque(PendingWrite), consistency : Consistency) : Array(Commands::Response)
        nothing = Array(Commands::Response).new
        manifest = @manifest
        node = manifest.slots[slot.id].primary.try { |primary| manifest.nodes[primary]? }
        return nothing if node.nil? || node.id == @id
        requests = writes.map do |write|
          parts = [write.request.to_value, write.id.to_value] of Value
          # They can be from different clients.
          parts << write.request.caller.to_value unless manifest.plugins.empty?
          parts.as(Value)
        end.to_a
        message = Wire::Request.new("cluster.write", value: requests, opts: Hash(String, Value){
          "slot" => slot.id.to_i64, "consistency" => consistency.to_s.downcase,
        })
        begin
          replies = ask(node, message).as(Array(Value))
          slot.written_elsewhere
          replies.map do |reply|
            reply = reply.as(Array(Value))
            next reply[1].as(Commands::Response) if reply[0] == true
            ClientError.new(reply[1].as(String), reply[2].as(String)).as(Commands::Response)
          end
        rescue ex : ClientError
          ex.code == "TRYAGAIN" ? nothing : [ex] of Commands::Response
        rescue IO::Error
          suspect(node.id)
          nothing
        end
      end

      # Carries out several writes for another node, which will repeat those that aren't answered.
      private def serve_writes(message : Wire::Request) : Commands::Response
        opts = message.opts.not_nil!
        id = opts["slot"].as(Int64)
        raise ClientError.new("BADREQUEST", "There is no slot #{id}") unless 0 <= id < @slots.size
        slot = @slots[id.to_i32]
        consistency = Consistency.for_write(opts["consistency"].as(String))
        writes = message.value.as(Array(Value)).map do |raw|
          parts = raw.as?(Array(Value))
          raise ClientError.new("BADREQUEST", "cluster.write takes pairs of a write and its id") unless parts && parts.size.in?(2, 3)
          caller = parts[2]?.try { |raw_caller| Wire::Request::Caller.from_value(raw_caller) } || Wire::Request::Caller::UNKNOWN
          request = BinaryPath.resolve(Wire::Request.from_value(parts[0]).by(caller))
          Commands::Schema.validate!(request)
          raise ClientError.new("BADREQUEST", "#{request.op} is not a write") unless Commands::Schema.writes?(request)
          # The rules about slots may have changed.
          raise try_again(slot) unless Commands::BatchExecutor.slot(@engine, request) == slot.id
          {request, WriteId.from_value(parts[1])}
        end
        outcomes = apply_in_order(slot, writes, consistency)
        raise try_again(slot) if outcomes.empty?
        confirmed(slot, outcomes, consistency, @settings.request_timeout).map do |response|
          reply = response.is_a?(ClientError) ? [false, response.code, response.detail] of Value : [true, response.as(Value)] of Value
          reply.as(Value)
        end
      end

      # Keeps the client from sending more than the node can hold.
      private def wait_for_room(session : Session) : Nil
        session.wait_for_room
        while @held.get >= MAX_HELD && !@stopped
          sleep 5.milliseconds
        end
      end

      # Whether the object store has been out of reach for so long that writes can't wait for it.
      private def store_gone? : Bool
        @control.outage >= @settings.store_timeout.total_milliseconds
      end

      private def no_store(applied : Bool) : ClientError
        ClientError.new("NOSTORE", "The object store can't be reached, so the write isn't persistent. #{applied ? "It may still take effect later" : "It had no effect"}.")
      end

      private def too_late : ClientError
        ClientError.new("TIMEOUT", "The write couldn't be confirmed in time. It may still take effect.")
      end

      # Lets writes fail that can't be confirmed.
      private def watch_writes : Nil
        pause(WRITE_CHECK)
        gone = store_gone?
        deadline = Cluster.clock - @settings.write_timeout.total_milliseconds.to_i64
        @slots.each(&.give_up(deadline, gone))
      end

      WRITE_CHECK = 50.milliseconds

      private def write_here(slot : Slot, request : Wire::Request, id : WriteId?, consistency : Consistency) : Slot::Outcome
        if slot.writable? && !consistency.eventual? && (consistency.durable? || slot.alone?) && store_gone?
          raise no_store(applied: slot.written?(id))
        end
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
        if limited && @engine.budget.exceeded?
          others_make_room? ? relieve : @engine.trim_memory(now)
        end
        outcome
      end

      # Makes room for a write. Returns false if that isn't possible at the moment, because this
      # node may not be allowed to remove anything, or because others have to do it.
      private def room?(now : Time) : Bool
        return true unless @engine.budget.exceeded?
        if others_make_room?
          relieve
          return false
        end
        begin
          @engine.make_room(now)
          true
        rescue ex : OutOfMemoryError
          # It may just not have been certain for a moment that this node is still the primary.
          # Otherwise, others may only need longer to evict what this one has copies of.
          raise ex unless @slots.any? { |slot| (slot.role.primary? || slot.role.replica?) && !slot.shard.victims(1, now).empty? }
          false
        end
      end

      # Whether the memory is full of copies of what other nodes are the primaries of. If this node only
      # evicted from its own slots then, hardly anything could stay in those.
      private def crowded_out? : Bool
        budget = @engine.budget
        return false if budget.policy.no_eviction?
        own = copies = 0_i64
        @slots.each do |slot|
          case slot.role
          when .primary? then own += slot.shard.used_bytes
          when .replica? then copies += slot.shard.used_bytes
          end
        end
        copies > own && own < budget.limit // (2 * @manifest.replication_factor)
      end

      @relieving = Atomic(Bool).new(false)
      # How much the primary of a slot is asked to remove at once.
      RELIEF_KEYS = 128
      # How long writes wait for that, in milliseconds. If it has no effect, this node evicts from its
      # own slots for as long as `SELF_HELP`.
      RELIEF_PATIENCE =   500
      SELF_HELP       = 1_000

      # Since when the others are being asked, or 0.
      @relief_since = Atomic(Int64).new(0_i64)
      @self_help_until = Atomic(Int64).new(0_i64)

      # Whether to wait for the primaries of the copies on this node to evict something. They may not be
      # able to, and writes must not depend on that.
      private def others_make_room? : Bool
        now = Cluster.clock
        return false if now < @self_help_until.get
        since = @relief_since.get
        return false if since > 0 && now - since > RELIEF_PATIENCE
        crowded_out?
      end

      # Has the primaries of the copies on this node evict some of what they have.
      private def relieve : Nil
        return if @relieving.swap(true)
        started = Cluster.clock
        @relief_since.set(started)
        Background.start do
          while @engine.budget.exceeded? && !@closed
            unless relieve_once && Cluster.clock - started <= RELIEF_PATIENCE
              @self_help_until.set(Cluster.clock + SELF_HELP)
              break
            end
          end
        rescue ex
          @self_help_until.set(Cluster.clock + SELF_HELP)
          Log.warn { "Can't free memory: #{ex.message}" }
        ensure
          @relief_since.set(0_i64)
          @relieving.set(false)
        end
      end

      # Returns false if there is nothing that others could evict.
      private def relieve_once : Bool
        budget = @engine.budget
        # A little more than necessary, so that the next writes don't have to wait again.
        excess = budget.used - budget.limit + budget.limit // 50
        now = FastClock.now
        asked = false
        @slots.select(&.role.replica?).sort_by! { |slot| -slot.shard.used_bytes }.each do |slot|
          break if excess <= 0
          writes = Deque(PendingWrite).new
          slot.shard.victims(RELIEF_KEYS, now).each do |path|
            break if excess <= 0
            excess -= slot.shard.memory_usage(path, now) || 0_i64
            writes << pending_write(slot, Wire::Request.new("del", Paths.join(path)).by(Wire::Request::Caller::INTERNAL), Consistency::Eventual, nil)
          end
          next if writes.empty?
          asked = true
          answers = forward_group(slot, writes, Consistency::Eventual)
          @engine.count_evicted(answers.count(1_i64))
          writes.each(&.answered)
        end
        # The primary sends the removals here like all writes.
        sleep 2.milliseconds if asked
        asked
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
          batch = Wire::Request.new("batch", nil, ops.map(&.to_value.as(Value)), whole).by(request.caller)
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
        deadline = Cluster.clock + @settings.write_timeout.total_milliseconds.to_i64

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
          raise no_store(applied: true) if store_gone?
          raise too_late if Cluster.clock > deadline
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
        }).by(request.caller)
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
        raise no_store(applied: false) if consistency.durable? && store_gone?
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
