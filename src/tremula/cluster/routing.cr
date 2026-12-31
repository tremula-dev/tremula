require "./node"
require "./scatter"
require "./writing"
require "./gate_check"

module Tremula
  module Cluster
    # Finding the right node for a request.
    #
    # Between nodes, the error TRYAGAIN means that the sender should look for the right node
    # again. Clients only get it for reads, once `Settings#request_timeout` is over.
    class Node
      # Carries out a request. `forwarded` ones come from another node, which will find
      # the right node itself if this isn't it. `session` is for the requests of one client,
      # which see the effects of each other in the order they arrive.
      def execute(request : Wire::Request, forwarded : Bool = false, session : Session = Session.new) : Commands::Response | Deferred
        case request.op
        when "replica.append"   then understood { receive_append(request) }
        when "replica.load"     then understood { receive_load(request) }
        when "replica.salvage"  then Deferred.blocking { understood { receive_lost(request) }.as(Commands::Response) }
        when "cluster.topology" then topology
        when "cluster.scatter"  then Deferred.blocking { serve_scatter(request) }
        when "cluster.write"    then Deferred.blocking { serve_writes(request) }
        when "cluster.relay"    then Deferred.blocking { relay(request) }
        when "cluster.ping"     then @council.answer_ping(request)
        when "cluster.prepare", "cluster.accept"
          understood { @council.vote(request) }
        when "cluster.manifest" then understood { receive_manifest(request) }
        when "cluster.drain"
          name = request.value.as(String?)
          drain(name)
          Hash(String, Value){"node" => name || @name, "leaving" => true}
        when "cluster.upgrade"
          Deferred.blocking do
            result = Hash(String, Value){"format" => upgrade.to_i64}
            waiting = outdated_nodes
            result["waiting_for"] = waiting.map { |node| "#{node.name} (#{node.version}#{", down" if node.suspended})".as(Value) } unless waiting.empty?
            result
          end
        when .starts_with?("plugin.") then session.enqueue_plugin { execute_plugin(request) }
        when "gate.check"             then Deferred.blocking { check_gates(request, forwarded) }
        when "save"                   then Deferred.blocking { save(request, forwarded) }
        when "index.create"           then create_index(request)
        when "index.drop"             then drop_index(request)
        when "shard.set_depth"        then set_depth(request.path.not_nil!, request.value.as(Int64).to_i32)
        when "shard.del_depth"        then set_depth(request.path.not_nil!, nil)
        when "dbsize"
          session.settle
          scatter(Wire::Request.new("children", ".").by(Wire::Request::Caller::INTERNAL)).as(Array(Value)).size.to_i64
        when "index.query", "memory.top", "flush"
          scatter(request, session)
        when "batch"
          route_to_slot(request, Commands::BatchExecutor.slot(@engine, request), forwarded, session)
        else
          op = Commands::Schema::OPS[request.op]?
          return @dispatcher.execute(request) unless op && (op.batchable || request.op.in?("call", "children", "memory.usage"))
          execute_at_path(request, forwarded, session)
        end
      end

      # Runs the block with something from another node. If that has a newer version than it should, this one stops.
      private def understood(& : -> T) : T forall T
        yield
      rescue ex : Storage::FormatError
        give_up(ex)
        raise ex
      end

      private def execute_at_path(request : Wire::Request, forwarded : Bool, session : Session) : Commands::Response | Deferred
        path = request.path || "."
        # Other nodes may not even know what that is.
        raise ClientError.new("NOCLASS", "There are no classes in this cluster") if request.op == "call" && @manifest.plugins.empty?
        segs = request.resolved_segments || @engine.parse_path(path)
        if @engine.router.route(segs).slot
          # Other paths that take part have to be in the same slot.
          return route_to_slot(request, Commands::BatchExecutor.slot(@engine, request), forwarded, session)
        end

        value = request.value
        if Scatter::READS.includes?(request.op) || Scatter::WRITES.includes?(request.op)
          scatter(request, session)
        elsif request.op.in?("set", "merge") && value.is_a?(Hash(String, Value)) && !conditional?(request)
          session.settle
          write_children(request, path, value, session)
        else
          raise InvalidPathError.new("#{request.op} can't use #{path.inspect}, which is above the ownership roots")
        end
      end

      private def consistency(request : Wire::Request, writes : Bool) : Consistency
        name = request.opts.try(&.["consistency"]?).as?(String)
        # What a call answers is often passed on, as in an order, so it had better not get lost.
        writes ? Consistency.for_write(name || (request.op == "call" ? "durable" : @settings.write_consistency)) : Consistency.for_read(name || "eventual")
      end

      # How up to date a replica has to be to answer reads.
      private def freshness_limit : Int64
        Cluster.clock - @settings.max_staleness.total_milliseconds.to_i64
      end

      # The slot and depth of a path if this node may answer an ordinary read of it.
      def local_route(dp : DottedPath | Pathological::EncodedPath) : {Slot, Int32}?
        id, depth = @engine.router.route_dotted(dp) || return
        slot = @slots[id]
        {slot, depth} if slot.readable?(Consistency::Eventual, freshness_limit)
      end

      # Runs the block with the slot read-locked if this node may answer an ordinary read. That is from the
      # application itself if it is `known` who it is from, and otherwise none that gates have to do with.
      def with_readable(slot : Slot, path : DottedPath | Pathological::EncodedPath, known : Bool, &) : Bool
        slot.read_sync do
          return false if !slot.readable?(Consistency::Eventual, freshness_limit) || !slot.pass_by(path, known)
          yield
          true
        end
      end

      # Whether simple eventual writes may take the dotted fast path directly on the local primary.
      def eventual_fast_write? : Bool
        @settings.write_consistency == "eventual" && !crowded?
      end

      # Attempts a zero-alloc eventual dotted write on the local primary slot.
      # Returns `{true, response}` if handled locally, or `{false, nil}` to fall back.
      def try_write_dotted_eventual(
        dp : DottedPath | Pathological::EncodedPath,
        raw : Wire::RawRequest,
        raw_payload : Bytes,
        session : Session,
      ) : {Bool, Commands::Response}
        return {false, nil.as(Commands::Response)} if session.waiting? || !eventual_fast_write?
        id, depth = @engine.router.route_dotted(dp) || return {false, nil.as(Commands::Response)}
        slot = @slots[id]
        return {false, nil.as(Commands::Response)} unless slot.writable?
        outcome = slot.write_dotted(dp, depth, raw, raw_payload, FastClock.now)
        return {false, nil.as(Commands::Response)} unless outcome.accepted
        if outcome.changed
          wake_replicators
          flush_soon
        end
        session.unsaved = true if outcome.changed && @disk
        {true, outcome.response}
      end

      # --- Other nodes ---

      # Sends a request to another node. If only this one can't reach it, a third one passes the
      # request on.
      private def ask(node : NodeInfo, request : Wire::Request, patience : Time::Span = @settings.request_timeout + 5.seconds) : Value
        request = signed(request)
        if @council.unreachable?(node.id)
          # Trying anyway would only take until the connection fails.
          relay = relay_to(node) || raise IO::Error.new("Node #{node.id} doesn't respond")
          request = Wire::Request.new("cluster.relay", value: request.to_value, opts: Hash(String, Value){"to" => node.id})
          node = relay
        end
        @peers.get(node).call(request, forwarded: true, timeout: patience)
      end

      # Tells other nodes who is behind a request, if they have gates or methods that may want to know. If they do,
      # but this node doesn't know that yet, they refuse a request that doesn't say it.
      private def signed(request : Wire::Request, lasting = false) : Wire::Request
        caller = request.caller
        # What goes on for longer has to be ready for gates that are added in the meantime.
        return request if !@manifest.asks_who? && !(lasting && @manifest.format >= Storage::Format::PLUGINS)
        opts = request.opts.try(&.dup) || Hash(String, Value).new
        opts[Wire::Request::Caller::OPTION] = caller.to_value
        Wire::Request.new(request.op, request.path, request.value, opts, request.plan_bytes, request.resolved_segments).by(caller)
      end

      private def relay_to(node : NodeInfo) : NodeInfo?
        return unless @council.unreachable?(node.id)
        relays = @council.relays(node.id)
        @manifest.nodes[relays.sample]? unless relays.empty?
      end

      # Passes on a request between two nodes that can't reach each other. TRYAGAIN means that
      # nobody knows if it had an effect.
      private def relay(message : Wire::Request) : Commands::Response
        target = message.opts.not_nil!["to"].as(String)
        node = @manifest.nodes[target]? || raise ClientError.new("TRYAGAIN", "Node #{target} is unknown here")
        request = Wire::Request.from_value(message.value)
        @peers.get(node).call(request, forwarded: true, timeout: @settings.request_timeout + 4.seconds)
      rescue ex : IO::Error
        raise ClientError.new("TRYAGAIN", "Node #{target} can't be reached: #{ex.message}")
      end

      # Subscribes to changes on another node. The caller has to close the connection.
      # `forwarded` requests aren't passed on once more.
      def follow(node : NodeInfo, request : Wire::Request, capacity : Int32, forwarded : Bool = false) : {Client, ClientSubscription}
        deadline = Cluster.clock + @settings.request_timeout.total_milliseconds.to_i64
        loop do
          return try_to_follow(node, request, capacity, forwarded)
        rescue ex : IO::Error
          raise ClientError.new("TRYAGAIN", "Node #{node.id} can't be reached: #{ex.message}") if forwarded || Cluster.clock > deadline || @stopped
          sleep 20.milliseconds
        end
      end

      private def try_to_follow(node : NodeInfo, request : Wire::Request, capacity : Int32, forwarded : Bool) : {Client, ClientSubscription}
        request = signed(request, lasting: true)
        if !forwarded && (relay = relay_to(node))
          opts = request.opts.try(&.dup) || Hash(String, Value).new
          opts["node"] = node.id
          request = Wire::Request.new(request.op, request.path, request.value, opts)
          node = relay
        end
        client = @peers.follow(node)
        begin
          {client, client.subscribe(request, capacity, forwarded: true)}
        rescue ex
          client.close
          raise ex
        end
      end

      # The other node whose changes a request from a node is about, if any.
      def followed_node(request : Wire::Request) : NodeInfo?
        id = request.opts.try(&.["node"]?).as?(String)
        return if id.nil? || id == @id
        @manifest.nodes[id]? || raise ClientError.new("TRYAGAIN", "Node #{id} is unknown here")
      end

      # --- Single slots ---

      private def route_to_slot(request : Wire::Request, id : Int32, forwarded : Bool, session : Session) : Commands::Response | Deferred
        slot = @slots[id]
        return write_to_slot(request, slot, forwarded, session) if Commands::Schema.writes?(request)
        # It has to see the writes that the client has sent before.
        return session.enqueue(id) { read_from_slot(request, slot, false) } if session.waiting?(id)
        read_from_slot(request, slot, forwarded)
      end

      private def read_from_slot(request : Wire::Request, slot : Slot, forwarded : Bool) : Commands::Response
        consistency = consistency(request, false)
        started = Cluster.clock
        deadline = started + @settings.request_timeout.total_milliseconds.to_i64
        attempt = 0
        loop do
          outcome = slot.read(request, FastClock.now, consistency, freshness_limit)
          return outcome.response if outcome.accepted
          raise try_again(slot) if forwarded
          reached, response, unreachable = consistency.eventual? ? forward_read(slot, request) : forward(slot, request, false)
          return response if reached

          # An outdated answer is better than none, if the client doesn't mind.
          if consistency.eventual? && (unreachable || Cluster.clock - started > HANDOVER_MS)
            found, response = read_outdated(slot, request)
            return response if found
          end
          raise try_again(slot) if Cluster.clock > deadline || @closed
          await_change(Math.min(100, 2 << Math.min(attempt, 6)).milliseconds)
          attempt += 1
        end
      end

      private def try_again(slot : Slot) : ClientError
        ClientError.new("TRYAGAIN", "Slot #{slot.id} has no reachable primary at the moment")
      end

      # How long it may normally take until a slot has a primary again after it was given to
      # another one. Reads wait for that rather than being answered from an outdated copy.
      HANDOVER_MS = 500

      # Like `forward`, but doesn't wait for a primary that hangs for as long as it takes to
      # be sure.
      private def forward_read(slot : Slot, request : Wire::Request) : {Bool, Commands::Response, Bool}
        reply = Channel({Bool, Commands::Response, Bool}).new(1)
        spawn { reply.send(forward(slot, request, false)) }
        select
        when result = reply.receive
          result
        when timeout(@settings.replica_timeout)
          {false, nil.as(Commands::Response), true}
        end
      end

      # Reads from any copy that can be found. Returns whether there is one.
      private def read_outdated(slot : Slot, request : Wire::Request) : {Bool, Commands::Response}
        outcome = slot.read(request, FastClock.now, Consistency::Outdated, 0_i64)
        return {true, outcome.response} if outcome.accepted
        manifest = @manifest
        manifest.slots[slot.id].in_sync.each do |id|
          node = manifest.nodes[id]? || next
          next if id == @id
          response = begin
            ask(node, outdated(request))
          rescue ex : ClientError
            next if ex.code == "TRYAGAIN"
            ex
          rescue IO::Error
            next
          end
          return {true, response.as(Commands::Response)}
        end
        {false, nil.as(Commands::Response)}
      end

      private def outdated(request : Wire::Request) : Wire::Request
        opts = request.opts.try(&.dup) || Hash(String, Value).new
        opts["consistency"] = "outdated"
        Wire::Request.new(request.op, request.path, request.value, opts, request.plan_bytes, request.resolved_segments).by(request.caller)
      end

      # Sends the request to the primary of the slot. Returns whether that gave a definite
      # result, and whether the primary can't be reached at all. Without a result, nobody knows
      # if a write had an effect, so it needs an id.
      private def forward(slot : Slot, request : Wire::Request, writes : Bool) : {Bool, Commands::Response, Bool}
        manifest = @manifest
        primary = manifest.slots[slot.id].primary
        node = manifest.nodes[primary]? if primary
        return {false, nil, false} if node.nil? || node.id == @id

        begin
          response = ask(node, request)
          slot.written_elsewhere if writes
          {true, response, false}
        rescue ex : ClientError
          {ex.code != "TRYAGAIN", ex, false}
        rescue IO::Error
          suspect(node.id)
          {false, nil, true}
        end
      end

      # The node to follow the changes of a path on, if it isn't this one.
      def remote_primary(path : String) : NodeInfo?
        id = slot_of(path) || return
        deadline = Cluster.clock + @settings.request_timeout.total_milliseconds.to_i64
        loop do
          return if @slots[id].writable?
          manifest = @manifest
          node = manifest.slots[id].primary.try { |primary| manifest.nodes[primary]? }
          return node if node && node.id != @id
          raise try_again(@slots[id]) if Cluster.clock > deadline
          sleep 20.milliseconds
        end
      end

      # The other nodes, if changes of a path can happen on any of them.
      def other_primaries(path : String) : Array(NodeInfo)
        return Array(NodeInfo).new if slot_of(path)
        @manifest.nodes.values.reject { |node| node.id == @id }
      end

      # --- All slots ---

      # The requests before this one have to be done, because they can be for any slot.
      private def scatter(request : Wire::Request, session : Session) : Commands::Response
        session.settle
        Commands::Schema.writes?(request) ? scatter_write(request) : scatter(request)
      end

      # Has a copy of everything it needs, because the next attempt can begin before this ends.
      private def start_part(results : Channel({Array(Int32), Commands::Response}), node_id : String?, request : Wire::Request, slots : Array(Int32), consistency : Consistency) : Nil
        spawn { results.send(run_part(node_id, request, slots, consistency)) }
      end

      # Runs the read on every slot, wherever that is.
      private def scatter(request : Wire::Request) : Commands::Response
        consistency = consistency(request, false)
        started = Cluster.clock
        deadline = started + @settings.request_timeout.total_milliseconds.to_i64
        # The nodes return everything, so that it can be combined correctly.
        part_request = request.op == "memory.top" ? Wire::Request.new("memory.top", opts: Hash(String, Value){"limit" => Int32::MAX.to_i64}).by(request.caller) : request
        remaining = (0...@slots.size).to_set
        parts = Array(Value).new
        attempt = 0

        until remaining.empty?
          if consistency.eventual? && Cluster.clock - started > HANDOVER_MS
            # An outdated answer is better than none, if the client doesn't mind.
            consistency = Consistency::Outdated
            part_request = outdated(part_request)
          end
          groups = remaining.group_by { |id| serving_node(id, consistency, attempt) }
          results = Channel({Array(Int32), Commands::Response}).new(groups.size)
          groups.each { |node_id, slots| start_part(results, node_id, part_request, slots, consistency) }
          failure : ClientError? = nil
          groups.size.times do
            done, response = receive_part(results, consistency.primary?) || break
            if response.is_a?(ClientError)
              failure = response
              next
            end
            remaining.subtract(done)
            parts << response unless done.empty?
          end
          raise failure if failure
          break if remaining.empty?
          if Cluster.clock > deadline
            raise ClientError.new("TRYAGAIN", "#{remaining.size} slots have no reachable primary at the moment")
          end
          await_change(Math.min(100, 2 << Math.min(attempt, 6)).milliseconds)
          attempt += 1
        end
        Scatter.combine(request, parts)
      end

      # Returns nil if the other nodes take so long that it is better to ask different ones.
      private def receive_part(results, patient : Bool)
        return results.receive if patient
        select
        when part = results.receive
          part
        when timeout(@settings.replica_timeout)
          nil
        end
      end

      # The node to read a slot from. Nil if there is none at the moment.
      private def serving_node(id : Int32, consistency : Consistency, attempt : Int32) : String?
        return @id if !consistency.primary? && @slots[id].readable?(consistency, freshness_limit)
        slot = @manifest.slots[id]
        return slot.primary if slot.in_sync.empty? || !consistency.outdated?
        slot.in_sync[attempt % slot.in_sync.size]
      end

      # Runs a read on some slots of one node. Returns the slots for which it worked, and the
      # combined response.
      private def run_part(node_id : String?, request : Wire::Request, slots : Array(Int32), consistency : Consistency) : {Array(Int32), Commands::Response}
        nothing = {Array(Int32).new, nil.as(Commands::Response)}
        return nothing unless node_id
        return read_part(request, slots, consistency) if node_id == @id

        node = @manifest.nodes[node_id]? || return nothing
        message = Wire::Request.new("cluster.scatter", value: request.to_value, opts: Hash(String, Value){
          "slots" => slots.map(&.to_i64.as(Value)), "epoch" => @epoch, "primary" => consistency.primary?,
        }).by(request.caller)
        reply = ask(node, message).as(Hash(String, Value))
        {reply["slots"].as(Array(Value)).map(&.as(Int64).to_i32), reply["value"].as(Commands::Response)}
      rescue ex : ClientError
        {Array(Int32).new, (ex unless ex.code == "TRYAGAIN").as(Commands::Response)}
      rescue IO::Error
        {Array(Int32).new, nil.as(Commands::Response)}
      end

      private def serve_scatter(message : Wire::Request) : Commands::Response
        opts = message.opts.not_nil!
        # The sender may know about an index or rule that this node doesn't, yet.
        if opts["epoch"].as(Int64) > @epoch
          begin
            @control.refresh
            adopt
          rescue ex
            @control.note(ex)
            raise ClientError.new("TRYAGAIN", "Can't get the current manifest: #{ex.message}")
          end
        end
        request = Wire::Request.from_value(message.value).by(message.caller)
        if ids = opts["ids"]?.as?(Array(Value))
          parsed = ids.to_h do |raw|
            slot, id = raw.as(Array(Value))
            {slot.as(Int64).to_i32, WriteId.from_value(id)}
          end
          done, response = write_part(request, parsed, consistency(request, true))
        else
          slots = opts["slots"]?.as?(Array(Value)) || raise ClientError.new("BADREQUEST", "cluster.scatter needs slots or ids")
          consistency = opts["primary"]? == true ? Consistency::Primary : consistency(request, false)
          done, response = read_part(request, slots.map(&.as(Int64).to_i32), consistency)
        end
        return response if response.is_a?(ClientError)
        Hash(String, Value){"slots" => done.map(&.to_i64.as(Value)), "value" => response}
      end

      private def read_part(request : Wire::Request, slots : Array(Int32), consistency : Consistency) : {Array(Int32), Commands::Response}
        limit = freshness_limit
        readable = slots.select { |id| @slots[id].readable?(consistency, limit) }
        return {readable, nil.as(Commands::Response)} if readable.empty?
        terms = readable.map { |id| @slots[id].term }
        response = readable.any? { |id| @slots[id].watchful? } ? read_slots(request, readable) : reader_of(readable).execute(request)
        # The data may have been dropped in the meantime.
        stayed = readable.each_with_index.all? { |id, i| @slots[id].term == terms[i] && !@slots[id].role.none? }
        stayed ? {readable, response} : {Array(Int32).new, nil.as(Commands::Response)}
      end

      private def reader_of(slots : Array(Int32)) : Commands::Dispatcher
        Commands::Dispatcher.new(@engine.only(slots), @broker, manage_memory: false)
      end

      # Each slot has to decide for itself what the caller may read.
      private def read_slots(request : Wire::Request, slots : Array(Int32)) : Commands::Response
        now = FastClock.now
        parts = slots.map do |id|
          response = @slots[id].read_part(reader_of([id]), request, now)
          return response if response.is_a?(ClientError)
          response.as(Value)
        end
        Scatter.combine(request, parts)
      end

      # --- Administration ---

      private def save(request : Wire::Request, forwarded : Bool) : Commands::Response
        repair = request.opts.try(&.["all"]?) == true
        before = @store.write_names if repair && !forwarded
        epoch = @manifest.epoch
        total = checkpoint_all(repair)
        return total if forwarded
        others = @manifest.nodes.values.reject { |node| node.id == @id }
        results = Channel(Int64 | Exception).new(others.size)
        others.each do |node|
          spawn do
            saved = ask(node, Wire::Request.new("save", opts: request.opts), 5.minutes)
            results.send(saved.as(Int64))
          rescue ex
            results.send(ex)
          end
        end
        others.size.times do
          case result = results.receive
          in Int64     then total += result
          in Exception then raise ClientError.new("ERR", "Not all nodes could save their slots: #{result.message}")
          end
        end
        if before
          if total < @slots.size || @manifest.epoch != epoch
            raise ClientError.new("ERR", "Only #{total} of #{@slots.size} slots could be saved for sure, because the cluster is changing. Try it again")
          end
          @store.collect_garbage(@manifest.nodes.keys, before) { @control.relist.slots.map(&.term) }
        end
        total
      end

      private def create_index(request : Wire::Request) : Value
        opts = request.opts.not_nil!
        definition = IndexDefinition.new(opts["name"].as(String), request.path.not_nil!, opts["field"].as(String))
        @engine.new_index(definition.name, definition.prefix, definition.field)
        change do |draft|
          if draft.indexes.any? { |index| index.name == definition.name }
            raise ClientError.new("ERR", "Index '#{definition.name}' already exists")
          end
          draft.indexes << definition
          true
        end
        @engine.indexes.get(definition.name).try(&.to_value)
      end

      private def drop_index(request : Wire::Request) : Value
        name = request.opts.not_nil!["name"].as(String)
        dropped = false
        change do |draft|
          dropped = !draft.indexes.reject! { |index| index.name == name }.nil? if draft.indexes.any? { |index| index.name == name }
          dropped
        end
        dropped
      end

      # Changes or removes a rule about ownership roots. All nodes have to apply it at about
      # the same time, so it is only for namespaces that aren't in use yet.
      private def set_depth(prefix : String, depth : Int32?) : Value
        current = @manifest.rules[prefix]?
        return !depth.nil? if current == depth
        rules = @manifest.rules.dup
        depth ? (rules[prefix] = depth) : rules.delete(prefix)
        # Raises if the rule makes no sense.
        ShardRouter.new(1, @manifest.default_depth, rules)

        probe = Wire::Request.new("exists", prefix, opts: Hash(String, Value){"consistency" => "primary"}).by(Wire::Request::Caller::INTERNAL)
        response = execute(probe)
        raise response if response.is_a?(ClientError)
        if response == true
          raise ClientError.new("ERR", "The shard depth can't be changed while there is data at #{prefix.inspect}")
        end
        change do |draft|
          depth ? (draft.rules[prefix] = depth) : draft.rules.delete(prefix)
          true
        end
        true
      end

      private def topology : Value
        manifest = @manifest
        nodes = Hash(String, Value).new
        manifest.nodes.each { |id, node| nodes[id] = node.to_value }
        rules = Hash(String, Value).new
        manifest.rules.each { |prefix, depth| rules[prefix] = depth.to_i64 }
        Hash(String, Value){
          "epoch"              => manifest.epoch,
          "format"             => manifest.format.to_i64,
          "node"               => @id,
          "replication_factor" => manifest.replication_factor.to_i64,
          "slot_count"         => manifest.slot_count.to_i64,
          "default_depth"      => manifest.default_depth.to_i64,
          "rules"              => rules,
          "nodes"              => nodes,
          "slots"              => manifest.slots.map do |slot|
            Hash(String, Value){
              "primary"  => slot.primary,
              "term"     => slot.term,
              "in_sync"  => slot.in_sync.map(&.as(Value)),
              "learners" => slot.learners.map(&.as(Value)),
            }.as(Value)
          end,
        }
      end
    end
  end
end
