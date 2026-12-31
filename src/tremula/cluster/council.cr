require "tremula/client"
require "./background"
require "./ballot"
require "./control"
require "./lease"
require "tremula/cluster/peer_pool"
require "./planner"

module Tremula
  module Cluster
    # Raised if a change needs the agreement of more nodes than can be reached. Nothing has
    # changed then.
    class NoQuorum < Error
    end

    # One node's part in what the nodes decide among themselves: who is alive, who may act as
    # a primary, and what the next manifest is.
    #
    # A majority is enough for each of these, and any two majorities have a node in common.
    # That is what makes it safe to take over from a node without knowing whether it is dead:
    #
    # - A primary needs a *permit* from a majority to accept writes and to answer `primary`
    #   reads. It gets one with each ping, and it lasts for half of the failover timeout.
    # - Whoever votes for taking over from a node hasn't given it a permit for that long, and
    #   won't give it another one. So when a majority has voted, all its permits are over.
    # - `replicated` writes need the replicas, which don't confirm any for a primary of an
    #   earlier term.
    #
    # A node counts as silent if a majority can't hear it. If only some can't, it stays what it
    # is: the others pass on requests to it (`relays`), and primaries that can't reach it get
    # other replicas.
    #
    # With one or two voters there is no majority without the node that failed. There, the
    # object store decides: whoever creates the next manifest first. The same goes if the network
    # falls apart so that no part has a majority. Nodes without one *withdraw* then: they stop,
    # store all they have, and leave the next decision to the object store. Once that is known of
    # so many that no majority can exist anywhere, a part that is left may decide there.
    #
    # All of this runs on a thread of its own, so that other work doesn't delay it.
    class Council
      # A node that has just joined may still be starting.
      FIRST_CONTACT_MS = 3000
      # Without copies elsewhere, a slot has to be loaded from the object store. That is only
      # worth it if its node is gone for more than a moment.
      LOST_MS = 2000
      # After how many times the failover timeout nobody waits for a silent node any more. A majority
      # that goes on without this node has said so in the object store long before that.
      GIVE_UP = 15
      # How often to look in the object store for what silent nodes have left there.
      LOOK_MS = 100
      # How long to try to get a majority.
      PATIENCE_MS  = 2000
      TICK         = 5.milliseconds
      CALL_TIMEOUT = 1.second

      # When another node was last heard from, not counting the time that this node was held up.
      class Contact
        # For how many times the timeout a node is excused completely. This node may have to go
        # through many replies after a pause.
        LENIENCE = 5

        def initialize(now : Int64)
          @at = Atomic(Int64).new(now)
          @last = Atomic(Int64).new(now)
        end

        def renew(now : Int64) : Nil
          @last.max(now)
          @at.max(now)
        end

        def silence(now : Int64) : Int64
          now - @at.get
        end

        # Has to be called when this node was held up for `gap` until `now`. On a busy machine, that can
        # happen all the time, and failures have to be noticed there, too. So whoever hasn't been
        # heard for a while isn't excused completely any more, and `tolerance` of each gap counts.
        # Whoever was silent before the gap still is.
        def excuse(now : Int64, gap : Int64, tolerance : Int64, timeout : Int64) : Nil
          before = now - gap
          if silence(before) < timeout && before - @last.get < timeout * LENIENCE
            @at.max(now)
          else
            @at.max(Math.min(now, @at.get + Math.max(0_i64, gap - tolerance)))
          end
        end
      end

      # What another node has said about when it last heard a third one: `ago` milliseconds before
      # this report, which arrived `at`. `ago` is nil if the third one is certainly gone.
      record Report, ago : Int64?, at : Int64 do
        # Whether it says that the third node is silent. Time that has passed since only counts up to
        # `validity`: if there is no newer report, it is the reporter that hasn't been heard, or this
        # node was held up, and that says nothing about the third one.
        def silent?(now : Int64, timeout : Int64, validity : Int64) : Bool
          ago = @ago || return true
          ago + Math.min(now - @at, validity) >= timeout
        end

        # Whether the third node is certain to have been heard within the timeout.
        def recent?(now : Int64, timeout : Int64) : Bool
          @ago.try { |ago| ago + now - @at < timeout } || false
        end
      end

      # The connection to another node, and what is known about it.
      private class Line
        getter node : NodeInfo
        property client : Client?
        # When it last showed that it is alive.
        @heard : Contact
        # When it last answered. If it only sends requests itself, it is alive, but of no use.
        @answered : Contact
        getter? met = false
        # Whether nothing is running at its address any more.
        property? crashed = false
        # Whether it can reach the object store. Nil if that isn't known yet.
        property healthy : Bool? = nil
        # Until when it lets this node act as a primary.
        getter permit_until = Atomic(Int64).new(0_i64)
        # When this node last gave it a permit.
        property granted_at : Int64 = Int64::MIN // 2
        # The last manifest for which it has said that everything confirmed before is stored.
        property settled = 0_i64
        getter wake = Channel(Nil).new(1)
        property? closed = false
        # Whether another run of the node has its address, so that this one is certainly over.
        property? replaced = false
        # What it last said about the other nodes.
        property reports = Hash(String, Report).new

        # `patience` is how much longer it may take to answer as long as it is heard, in ms.
        def initialize(@node : NodeInfo, @patience : Int64)
          @heard = Contact.new(Cluster.clock)
          @answered = Contact.new(Cluster.clock)
        end

        def hear : Nil
          @met = true
          @crashed = false
          @heard.renew(Cluster.clock)
        end

        def answer : Nil
          hear
          @answered.renew(Cluster.clock)
        end

        # Doesn't hold it against the node that this one was held up.
        def excuse(now : Int64, gap : Int64, tolerance : Int64, timeout : Int64) : Nil
          @heard.excuse(now, gap, tolerance, timeout)
          @answered.excuse(now, gap, tolerance, timeout)
        end

        def silence : Int64
          now = Cluster.clock
          Math.max(0_i64, Math.max(@heard.silence(now), @answered.silence(now) - @patience))
        end

        def nudge : Nil
          select
          when @wake.send(nil)
          else
          end
        end

        def close : Nil
          @closed = true
          nudge
          @client.try(&.close)
        end
      end

      # Whose permits this node needs, and how many.
      private record Electorate, lines : Array(Line), needed : Int32 do
        def permit?(now : Int64) : Bool
          return true if @needed == 0
          count = 0
          @lines.each { |line| count += 1 if line.permit_until.get > now }
          count >= @needed
        end
      end

      getter id : String
      # The copies of this node, some of which may be able to replace a primary.
      property slots = Array(Slot).new
      @lines = Hash(String, Line).new
      # Nil if this node has no say.
      @electorate : Electorate? = nil
      @vote = Vote.new
      # Guards the votes, and the permits, which depend on them.
      @mutex = Sync::Mutex.new
      @membership = Sync::Mutex.new
      @round = Atomic(Int64).new(0_i64)
      @timeout_ms : Int64
      @permit_ms : Int64
      @ping_interval : Time::Span
      @report_validity : Int64
      @closed = false
      @busy = Atomic(Bool).new(false)
      # Backs off if the others don't agree that a node is silent.
      @retry_at = 0_i64
      @failures = 0
      @suspected_at : Int64? = nil
      @connected_since : Int64? = nil
      @connected_at = 0_i64
      # When this node last voted for something.
      @voted_at = 0_i64
      # The epoch after which this node has withdrawn, if it has.
      @withdrawn_after = Atomic(Int64).new(-1_i64)
      # The last epoch for which it has also said so in the object store.
      @stated_after = Atomic(Int64).new(-1_i64)
      # The epoch whose assignments this node has put into effect.
      @effective = Atomic(Int64).new(0_i64)
      # The last manifest for which everything that was confirmed before it is in the object store.
      @settled = Atomic(Int64).new(0_i64)
      # Since when it has no majority, counting from the last decision.
      @isolated_since : Int64? = nil
      @isolated_epoch = 0_i64
      @checked_at = 0_i64
      @probed_at = 0_i64
      # What silent nodes have left in the object store.
      @withdrawals = Hash(String, Withdrawal).new
      @looking = Atomic(Bool).new(false)
      @looked_at = 0_i64

      # Where nodes that withdraw say so.
      property store : Storage::SlotStore?
      # Whether to wait for nodes that have journals (`Settings#recovery_wait`).
      property? patient = false
      # After what time without the object store others take over from this node, in ms.
      property max_outage : Int64 = 1000_i64
      # Called to store everything and call `retire`.
      property on_withdraw : Proc(Nil)?
      # Called again and again while a node is silent.
      property on_silent : Proc(String, Nil)?

      # What a node has left behind in the object store: after which epoch it stopped, and what
      # it had voted for by then.
      private record Withdrawal, epoch : Int64, accepted : Vote::Accepted? do
        def self.from_value(value : Value) : Withdrawal
          epoch, ballot, manifest = value.as(Array(Value))
          accepted = Vote::Accepted.new(Ballot.from_value(ballot), Manifest.decode(manifest.as(Bytes))) if ballot
          new(epoch.as(Int64), accepted)
        end
      end

      def initialize(@id : String, @control : Control, @lease : Lease, @peers : PeerPool, @lane : Background::Lane)
        @timeout_ms = @control.manifest.failover_ms
        @permit_ms = @timeout_ms // 2
        @ping_interval = (@timeout_ms / 6).milliseconds
        # Reports normally arrive twice in each interval.
        @report_validity = @timeout_ms // 3
        adopt(@control.manifest)
        @lane.start("tremula monitor") { monitor }
      end

      def close : Nil
        @closed = true
        @membership.synchronize { @lines.each_value(&.close) }
      end

      # Whether this node can be sure that nobody has taken over from it.
      def certain? : Bool
        now = Cluster.clock
        now < @lease.valid_until && !withdrawn? && (@electorate.try(&.permit?(now)) || false)
      end

      # Whether this node has stopped until there is another manifest.
      def withdrawn? : Bool
        @withdrawn_after.get >= @effective.get
      end

      # Whether the others can find out that this node has stopped. Until then, they may have to wait
      # for as long as it renews its lease.
      private def stated? : Bool
        @stated_after.get >= @effective.get
      end

      # Has to be called when the object store says that this node has stopped after `epoch`.
      def stated(epoch : Int64) : Nil
        @stated_after.max(epoch)
      end

      # Has to be called once all slots have the roles of `epoch`. Before that, this node isn't
      # allowed to act on it.
      def in_effect(epoch : Int64) : Nil
        @effective.set(epoch)
      end

      # Has to be called when everything is in the object store that was confirmed before the
      # manifest `epoch` was in effect.
      def settled(epoch : Int64) : Nil
        @settled.max(epoch)
      end

      # Follows a change of the members.
      def adopt(manifest : Manifest) : Nil
        @membership.synchronize do
          return if @closed
          # Other fibers use these without a lock, so the hash is never changed in place.
          lines = @lines.dup
          lines.reject! do |id, line|
            next false if manifest.nodes.has_key?(id)
            line.close
            true
          end
          manifest.nodes.each_value do |node|
            next if node.id == @id || lines.has_key?(node.id)
            line = lines[node.id] = Line.new(node, @timeout_ms * 3)
            @lane.start("tremula ping") { ping(line) }
          end
          @lines = lines
          voters = manifest.voters
          @electorate = if voters.includes?(@id)
                          Electorate.new(voters.compact_map { |id| lines[id]? }, majority(voters) - 1)
                        end
        end
      end

      private def majority(voters : Array(String)) : Int32
        voters.size // 2 + 1
      end

      # --- Who is alive ---

      # Looks after a node at once, because a request to it has failed.
      def suspect(id : String) : Nil
        @lines[id]?.try(&.nudge)
      end

      private def ping(line : Line) : Nil
        until @closed || line.closed?
          begin
            client = line.client
            if client.nil? || client.closed?
              client = line.client = @peers.connect(line.node, CALL_TIMEOUT)
            end
            exchange(line, client)
          rescue PeerPool::RefusedError
            line.crashed = true
          rescue ex : ClientError
            # Another node, or a new run of this one, has its address now.
            line.crashed = line.replaced = true if ex.code == "NOTME"
          rescue ex : IO::Error
            Log.debug { "Pinging #{line.node.id}: #{ex.message}" }
            # Connecting again shows whether the node is still there.
            next line.client = nil if line.client
          rescue ex
            @control.note(ex)
            Log.warn { "Pinging #{line.node.id}: #{ex.message}" } unless @closed || line.closed?
            line.client.try(&.close)
            line.client = nil
          end
          select
          when line.wake.receive
          when timeout(@ping_interval)
          end
        end
      ensure
        line.client.try(&.close)
      end

      private def exchange(line : Line, client : Client) : Nil
        sent = Cluster.clock
        epoch = @effective.get
        reply = client.call(Wire::Request.new("cluster.ping", opts: Hash(String, Value){
          "from" => @id, "to" => line.node.id, "epoch" => epoch, "settled" => @settled.get, "permit" => @lease.valid?, "heard" => heard,
        }), forwarded: true, timeout: CALL_TIMEOUT).as(Hash(String, Value))
        line.answer
        note_reports(line, reply["heard"])
        line.permit_until.max(sent + @permit_ms) if reply["permit"] == true
        line.healthy = reply["healthy"] == true
        fetch(client) if reply["epoch"].as(Int64) > @control.manifest.epoch
      end

      # How long each other node has been silent, in milliseconds, or -1 if it is
      # certainly gone.
      private def heard : Value
        result = Hash(String, Value).new
        @lines.each do |id, line|
          result[id] = line.crashed? ? -1_i64 : (line.met? || silent?(line) ? line.silence : 0_i64)
        end
        result
      end

      private def note_reports(line : Line, heard : Value) : Nil
        now = Cluster.clock
        line.reports = heard.as(Hash(String, Value)).transform_values do |ago|
          ago = ago.as(Int64)
          Report.new(ago < 0 ? nil : ago, now)
        end
      end

      # Gets the manifest of a node that has a newer one.
      private def fetch(client : Client) : Nil
        bytes = client.call(Wire::Request.new("cluster.manifest"), forwarded: true, timeout: CALL_TIMEOUT)
        @control.install(Manifest.decode(bytes.as(Bytes)))
      end

      def answer_ping(request : Wire::Request) : Value
        opts = check_recipient(request)
        from = opts["from"].as(String)
        line = @lines[from]?
        if line
          line.hear
          line.settled = Math.max(line.settled, opts["settled"].as(Int64))
          note_reports(line, opts["heard"])
        end
        current = @control.manifest.epoch
        permit = @mutex.synchronize do
          # Without a lease, a node has no use for a permit, and others may be about to replace it.
          next false unless opts["permit"] == true
          # Whoever doesn't know the manifest doesn't know either if it is still a primary.
          next false if line.nil? || opts["epoch"].as(Int64) < current
          next false if @vote.epoch > current && (@vote.sealed? || @vote.shunned.includes?(from))
          line.granted_at = Cluster.clock
          true
        end
        Hash(String, Value){"epoch" => current, "permit" => permit, "healthy" => !ailing?, "heard" => heard}
      end

      private def check_recipient(request : Wire::Request) : Hash(String, Value)
        opts = request.opts.not_nil!
        raise ClientError.new("NOTME", "This is node #{@id}, not #{opts["to"]}") unless opts["to"] == @id
        opts
      end

      # Takes over from nodes that have been silent for too long.
      private def monitor : Nil
        last = Cluster.clock
        until @closed
          begin
            sleep TICK
            now = Cluster.clock
            tolerance = Math.max(20_i64, @timeout_ms // 3)
            if now - last > tolerance
              # This node was the one that didn't respond.
              @lines.each_value(&.excuse(now, now - last, tolerance, @timeout_ms))
            end
            last = now
            drop_silent
            probe_after = Math.max(@max_outage // 3, 50_i64)
            if @control.outage >= probe_after && now - @probed_at >= probe_after
              @probed_at = now
              @control.probe
            end
            next if now < @retry_at || @busy.get || !@lease.valid?
            manifest = @control.manifest
            me = manifest.nodes[@id]? || next
            if manifest.epoch != @isolated_epoch
              @isolated_epoch = manifest.epoch
              @isolated_since = nil
            end
            silent = manifest.nodes.keys.select { |id| silent?(id) }.to_set
            # Stopping is of no use to anyone who doesn't know about it.
            next if withdrawn? && !stated? && withdraw?(manifest, me, now)
            # It has to give the others the time to object.
            waits = now < @alone_until && !me.suspended
            if waits
              next if withdraw?(manifest, me, now) || !silent.empty?
            elsif sealed?(manifest)
              # Only the object store can go on from here.
              next arbitrate(manifest, silent, now) unless me.suspended
            elsif unfinished?(manifest, now) && manifest.voters.count { |id| !silent.includes?(id) } >= majority(manifest.voters)
              next finish
            end
            next if withdraw?(manifest, me, now)
            if me.suspended
              come_back(manifest, now)
            elsif relieve(manifest, silent, now)
              next
            elsif !silent.empty? && now - @checked_at >= LOOK_MS // 10
              @checked_at = now
              take_over(manifest, silent, now) || (contact?(manifest.voters, now) && detour(manifest, silent))
            elsif silent.empty?
              @suspected_at = nil
            end
          rescue ex
            @control.note(ex)
            Log.warn { "Cluster monitor: #{ex.message}" } unless @closed
          end
        end
      end

      # Gives up all requests to silent nodes, so that they can go another way.
      private def drop_silent : Nil
        @lines.each { |id, line| @on_silent.try(&.call(id)) if silent?(line) }
      end

      # Whether this node leaves the next decision to the object store.
      private def sealed?(manifest : Manifest) : Bool
        @mutex.synchronize { @vote.sealed? && @vote.epoch > manifest.epoch }
      end

      # Whether a majority can't hear the node.
      def silent_for_most?(voters : Array(String), id : String, now : Int64) : Bool
        # There is nobody else to ask.
        return true if voters.size < Control::MIN_COUNCIL
        count = voters.count do |voter|
          next silent?(id) if voter == @id
          line = @lines[voter]?
          next false if line.nil? || voter == id || silent?(line)
          line.reports[id]?.try(&.silent?(now, @timeout_ms, @report_validity)) || false
        end
        count >= majority(voters)
      end

      # The pairs of nodes that can't reach each other, in both orders. They are of no use to
      # each other as copies of the same slot.
      def apart : Set({String, String})
        result = Set({String, String}).new
        now = Cluster.clock
        @lines.each do |id, line|
          if silent?(line)
            result << {@id, id} << {id, @id}
          else
            line.reports.each do |other, report|
              result << {id, other} << {other, id} if report.silent?(now, @timeout_ms, @report_validity)
            end
          end
        end
        result
      end

      # The nodes that can pass on requests to one that this node can't reach.
      def relays(id : String) : Array(String)
        now = Cluster.clock
        @lines.compact_map do |other, line|
          next if other == id || silent?(line)
          other if line.reports[id]?.try(&.recent?(now, @timeout_ms))
        end
      end

      # Whether requests to the node have to go through another one.
      def unreachable?(id : String) : Bool
        silent?(id)
      end

      # --- Without a majority ---

      # Stops if there has been no majority for a while. Others may be able to go on only if they
      # know that this node doesn't. Returns whether it has just done that.
      private def withdraw?(manifest : Manifest, me : NodeInfo, now : Int64) : Bool
        voters = manifest.voters
        # A suspended node has no say, but may have the only copies of some slots.
        relevant = me.suspended ? manifest.slots.any? { |slot| slot.primary == @id } : voters.size >= Control::MIN_COUNCIL
        unless relevant && !contact?(voters, now)
          @isolated_since = nil
          return false
        end
        since = (@isolated_since ||= now)
        return false if stated? || now - since < @timeout_ms * 4 || @effective.get != manifest.epoch
        act("Withdrawing") do
          @on_withdraw.try(&.call)
          Log.warn { "Node #{@id} can't reach most other nodes. It stops until there is a decision" }
        end
        true
      end

      # Whether a majority answers this node.
      private def contact?(voters : Array(String), now : Int64) : Bool
        voters.count { |id| id == @id || @lines[id]?.try { |line| line.permit_until.get > now } } >= majority(voters)
      end

      # Stops acting on the manifest `epoch`, and returns what others have to know about that. It
      # is only true once everything is stored.
      def retire(epoch : Int64) : Value
        raise Error.new("There is a newer manifest than #{epoch}") unless @control.manifest.epoch == epoch
        @withdrawn_after.set(epoch)
        accepted = @mutex.synchronize do
          @vote.turn_to(epoch + 1)
          raise Error.new("There is a newer manifest than #{epoch}") unless @vote.epoch == epoch + 1
          @vote.withdraw
          @vote.accepted
        end
        # Permits that it has given to others are over after this.
        sleep (@permit_ms + 1).milliseconds
        [epoch, accepted.try(&.ballot.to_value), accepted.try(&.manifest.encode)] of Value
      end

      # Tries to decide with the object store. Larger parts go first.
      private def arbitrate(manifest : Manifest, silent : Set(String), now : Int64) : Nil
        since = (@isolated_since ||= now)
        voters = manifest.voters
        missing = voters.count { |id| silent.includes?(id) }
        rank = voters.reject { |id| silent.includes?(id) }.index(@id) || 0
        return if now - since < (missing + 4) * @timeout_ms + rank * @timeout_ms // 3
        # A majority would have replaced this node by now, and the object store would say so. If there is
        # one that can't reach the object store, it can't confirm any durable writes, either.
        after = manifest.epoch if silent.all? { |id| given_up?(id) }
        act("Deciding without a majority") do
          look(silent)
          @control.arbitrate(after: after) do |draft|
            others = silent & draft.nodes.keys.to_set
            suspend(draft, others)
          end
          Log.warn { "No part of the cluster has a majority. This one goes on without #{silent.join(", ")}" } unless silent.empty?
        end
      end

      # Finds out whether silent nodes have withdrawn.
      private def look(silent : Set(String)) : Nil
        store = @store || return
        found = Hash(String, Withdrawal).new
        silent.each do |id|
          store.withdrawal(id).try { |statement| found[id] = Withdrawal.from_value(statement) }
        end
        @withdrawals = found
      end

      private def look_later(silent : Set(String), now : Int64) : Nil
        return if now - @looked_at < LOOK_MS || @looking.swap(true)
        @looked_at = now
        Background.start do
          look(silent)
        rescue ex
          @control.note(ex)
          Log.debug { "Looking after silent nodes: #{ex.message}" }
        ensure
          @looking.set(false)
        end
      end

      # Takes over from silent nodes as far as that is possible at the moment.
      private def suspend(draft : Manifest, silent : Set(String)) : Bool
        gone = silent.select { |id| @lines[id]?.try(&.replaced?) }.to_set
        Planner.suspend(draft, silent, @id, claims(draft, silent), stored: retired(draft, silent), gone: gone, idle: idle(silent))
      end

      # Whether a node has been silent for so long that the object store has to do without it. What it
      # has confirmed as durable is there, and before anyone loads its slots, it is kept from adding
      # anything (`SlotStore#fence`).
      private def given_up?(id : String) : Bool
        @lines[id]?.try { |line| line.silence >= @timeout_ms * GIVE_UP } || false
      end

      # The nodes that nothing is expected from any more: they have stopped, and have nothing that the
      # object store doesn't have, or have been gone for too long.
      private def retired(manifest : Manifest, silent : Set(String)) : Set(String)
        silent.select do |id|
          node = manifest.nodes[id]? || next false
          next true if given_up?(id) && !(patient? && node.journal)
          # It can't have done anything after it was suspended.
          last = node.suspended ? node.since - 1 : manifest.epoch
          @withdrawals[id]?.try { |withdrawal| withdrawal.epoch >= last } || false
        end.to_set
      end

      # The nodes that are gone for more than a moment, and up to which manifest everything they
      # confirmed is certainly stored.
      private def idle(silent : Set(String)) : Hash(String, Int64)
        result = Hash(String, Int64).new
        silent.each do |id|
          line = @lines[id]? || next
          result[id] = line.settled if line.crashed? || line.silence >= Math.max(LOST_MS, @timeout_ms)
        end
        result
      end

      # Goes on without replicas that others can reach, but this node can't.
      private def detour(manifest : Manifest, silent : Set(String)) : Nil
        # If the others will notice, too, a change now would only hold them up.
        silent = silent.select { |id| @lines[id]?.try { |line| line.silence >= @timeout_ms * 2 } }.to_set
        return unless Planner.detour(manifest.copy, @id, silent)
        act("Replacing replicas") do
          @control.update { |draft| draft.voters.includes?(@id) && Planner.detour(draft, @id, silent) }
          Log.warn { "Node #{@id} can't reach #{silent.join(", ")}, but others can. It uses other replicas" }
        end
      end

      # Whether something was voted for, but isn't decided after a while. Until it is, the nodes
      # that would lose something can't do anything.
      private def unfinished?(manifest : Manifest, now : Int64) : Bool
        @mutex.synchronize { @vote.epoch > manifest.epoch && (@vote.accepted || !@vote.shunned.empty?) && now - @voted_at > @timeout_ms * 4 }
      end

      private def finish : Nil
        act("Finishing a decision") { @control.update { true } }
      end

      # Whether this node can't reach the object store.
      private def ailing? : Bool
        @control.outage >= @max_outage || @lease.ailing?
      end

      # Takes over from nodes that respond, but can't reach the object store. They can't make anything
      # durable. If most nodes can't, that is no reason for a change. Returns whether there are any.
      private def relieve(manifest : Manifest, silent : Set(String), now : Int64) : Bool
        voters = manifest.voters
        ill = voters.select { |id| !silent.includes?(id) && @lines[id]?.try(&.healthy) == false }.to_set
        return false if ill.empty? || ailing?
        well = voters.select { |id| id == @id || (!silent.includes?(id) && @lines[id]?.try(&.healthy)) }
        return false if well.size < majority(voters)
        since = (@relieving_since ||= now)
        rank = well.index(@id) || 0
        return true if now - since < Math.min(rank * TICK.total_milliseconds, @timeout_ms)
        act("Taking over from #{ill.join(", ")}") do
          @control.update do |draft|
            next false unless draft.voters.includes?(@id)
            Planner.suspend(draft, ill & draft.voters.to_set, @id)
          end
          Log.warn { "Nodes #{ill.join(", ")} can't reach the object store. Others take over" }
          @control.failovers.add(ill.size.to_i64)
          @relieving_since = nil
        end
        true
      end

      @relieving_since : Int64? = nil

      # Whether a node hasn't responded for too long.
      def silent?(id : String) : Bool
        @lines[id]?.try { |line| silent?(line) } || false
      end

      private def silent?(line : Line) : Bool
        line.crashed? || line.silence >= (line.met? ? @timeout_ms : Math.max(@timeout_ms, FIRST_CONTACT_MS))
      end

      # Returns whether there is something to take over.
      private def take_over(manifest : Manifest, unheard : Set(String), now : Int64) : Bool
        voters = manifest.voters
        silent = unheard.select { |id| silent_for_most?(voters, id, now) }.to_set
        if silent.empty?
          @suspected_at = nil
          return false
        end
        # They may have slots that nobody else has a copy of.
        look_later(silent, now) if manifest.slots.any? { |slot| slot.primary.try { |id| silent.includes?(id) && manifest.nodes[id]?.try(&.suspended) } }
        unless suspend(manifest.copy, silent)
          @suspected_at = nil
          return false
        end
        # All nodes notice this at about the same time, but one of them is enough.
        since = (@suspected_at ||= now)
        rank = voters.reject { |id| silent.includes?(id) }.index(@id) || 0
        return true if now - since < Math.min(rank * TICK.total_milliseconds, @timeout_ms)
        act("Taking over from #{silent.join(", ")}") do
          changed = false
          @control.update do |draft|
            # Others may have decided that it is this node that doesn't respond.
            next changed = false unless draft.voters.includes?(@id)
            changed = suspend(draft, silent)
          end
          if changed
            Log.warn { "Nodes #{silent.join(", ")} don't respond. Others take over" }
            @control.failovers.add(silent.size.to_i64)
          end
        end
        true
      end

      # The slots of silent nodes that this node can replace them for.
      private def claims(manifest : Manifest, silent : Set(String)) : Set(Int32)
        result = Set(Int32).new
        return result if silent.empty?
        manifest.slots.each_with_index do |slot, id|
          next unless slot.backups.includes?(@id) && slot.primary.try { |primary| silent.includes?(primary) }
          result << id if @slots[id]?.try(&.vouches?(slot.term, slot.backed_since))
        end
        result
      end

      # Gets its say back once it has been in contact with a majority for a while.
      private def come_back(manifest : Manifest, now : Int64) : Nil
        return if ailing?
        voters = manifest.voters
        # They have to reach it, too, or they would soon give it up again.
        known = voters.count { |id| id == @id || @lines[id]?.try(&.reports[@id]?).try(&.recent?(now, @timeout_ms)) }
        unless voters.empty? || (contact?(voters, now) && known >= majority(voters))
          # A short gap doesn't mean much.
          @connected_since = nil if now - @connected_at >= @timeout_ms
          come_back_alone if now >= @alone_at && voters.all? { |id| given_up?(id) }
          return
        end
        @alone_wait = ALONE_WAIT_MS
        @connected_at = now
        since = (@connected_since ||= now)
        return if now - since < @timeout_ms * 4
        act("Coming back") do
          @control.update do |draft|
            node = draft.nodes[@id]?
            next false if node.nil? || !node.suspended
            draft.nodes[@id] = node.copy_with(suspended: false)
            true
          end
          @connected_since = nil
          Log.info { "Node #{@id} is back" }
        end
      end

      # How long a node that was replaced waits before it asks again whether the others are still there.
      ALONE_WAIT_MS =  3_000_i64
      ALONE_MAX_MS  = 60_000_i64
      @alone_wait = ALONE_WAIT_MS
      @alone_at = 0_i64
      @alone_until = 0_i64

      # Gets its say back when none of the voters responds. That takes nothing from anyone, so nobody has
      # to agree. If they are still there, they find that in the object store, and give up this node again
      # at once. If they don't, it can go on without them.
      private def come_back_alone : Nil
        @alone_at = Cluster.clock + @alone_wait
        @alone_wait = Math.min(@alone_wait * 2, ALONE_MAX_MS)
        act("Coming back alone") do
          # It isn't known yet when they can see it.
          @alone_until = Int64::MAX
          begin
            @control.change_own do |draft|
              node = draft.nodes[@id]?
              next false if node.nil? || !node.suspended
              draft.nodes[@id] = node.copy_with(suspended: false)
              true
            end
          ensure
            @alone_until = Cluster.clock + @timeout_ms * GIVE_UP
          end
        end
      end

      # Runs the block without holding up the monitor. It may have to wait for the object store.
      private def act(what : String, &block : ->) : Nil
        @busy.set(true)
        Background.start do
          begin
            block.call
            @failures = 0
            @suspected_at = nil
          rescue ex
            @control.note(ex)
            Log.warn { "#{what}: #{ex.message}" } if @failures == 0
            @failures += 1
            @retry_at = Cluster.clock + Math.min(250, 10 << Math.min(@failures, 7))
          ensure
            @busy.set(false)
          end
        end
      end

      # --- Decisions ---

      # Gets a majority to agree on the manifest that follows `base`. Returns that, which may be
      # the proposal of another node.
      def decide(base : Manifest, draft : Manifest) : Manifest
        voters = base.voters
        needed = majority(voters)
        deadline = Cluster.clock + PATIENCE_MS
        proposed = false
        hopeless = 0
        attempt = 0
        loop do
          current = @control.manifest
          return current if current.epoch > base.epoch
          if Cluster.clock > deadline || hopeless > 3 || @closed
            message = "Only a minority of the #{voters.size} nodes agree on manifest #{draft.epoch}"
            raise proposed ? Control::UnknownOutcome.new(message) : NoQuorum.new(message)
          end
          attempt += 1

          ballot = Ballot.new(@round.add(1) + 1, @id)
          promises = ask(voters, needed, base) { |id| prepare_request(id, draft.epoch, ballot) }
          hopeless = promises.unreachable > voters.size - needed ? hopeless + 1 : 0
          if promises.agreed.size < needed
            back_off(attempt, promises)
            next
          end
          # What may have been decided already must not change.
          earlier = promises.agreed.compact_map { |reply| accepted(reply) }.max_by?(&.ballot).try(&.manifest)
          manifest = earlier || draft
          proposed ||= manifest.author == draft.author
          value = manifest.encode
          votes = ask(voters, needed, base) do |id|
            Wire::Request.new("cluster.accept", value: value, opts: Hash(String, Value){"to" => id, "epoch" => draft.epoch, "ballot" => ballot.to_value, "bound" => !earlier.nil?})
          end
          if votes.agreed.size >= needed
            # Otherwise, the others may have been told not to wait for this node.
            raise Control::UnknownOutcome.new("The lease of node #{@id} ended before manifest #{draft.epoch} was decided") unless @lease.valid?
            return manifest
          end
          back_off(attempt, votes)
        end
      end

      private def prepare_request(id : String, epoch : Int64, ballot : Ballot, seal : Bool = false) : Wire::Request
        Wire::Request.new("cluster.prepare", opts: Hash(String, Value){"to" => id, "epoch" => epoch, "ballot" => ballot.to_value, "seal" => seal})
      end

      private def accepted(reply : Hash(String, Value)) : Vote::Accepted?
        ballot = reply["accepted"]? || return
        Vote::Accepted.new(Ballot.from_value(ballot), Manifest.decode(reply["manifest"].as(Bytes)))
      end

      private class Poll
        getter agreed = Array(Hash(String, Value)).new
        property unreachable = 0
        # How long to wait until others can agree.
        property early_ms = 0_i64
      end

      private def back_off(attempt : Int32, poll : Poll) : Nil
        pause = poll.early_ms + Random.rand(1..(2 << Math.min(attempt, 5)))
        pause = Math.max(pause, 10) if poll.unreachable > 0
        sleep pause.milliseconds
      end

      # Sends a request to all `ids`, and returns once `needed` have agreed or no more replies
      # can be expected.
      private def ask(ids : Array(String), needed : Int32, base : Manifest, &block : String -> Wire::Request) : Poll
        replies = Channel(Hash(String, Value)?).new(ids.size)
        ids.each { |id| spawn { replies.send(consult(id, base, block.call(id))) } }
        poll = Poll.new
        deadline = Time.instant + Math.max(@timeout_ms * 2, 100).milliseconds
        ids.size.times do |i|
          reply = select
          when received = replies.receive
            received
          when timeout(Math.max(0.0, (deadline - Time.instant).total_milliseconds).milliseconds)
            poll.unreachable += ids.size - i
            break
          end
          if reply.nil?
            poll.unreachable += 1
            next
          end
          if reply["status"] == "ok"
            poll.agreed << reply
            break if poll.agreed.size >= needed
          else
            reply["round"]?.as?(Int64).try { |round| @round.max(round) }
            reply["wait"]?.as?(Int64).try { |wait| poll.early_ms = Math.max(poll.early_ms, wait) }
          end
        end
        poll
      end

      # Returns nil if the node can't be reached.
      private def consult(id : String, base : Manifest, request : Wire::Request) : Hash(String, Value)?
        return vote(request) if id == @id
        line = @lines[id]? || return
        deadline = Cluster.clock + @timeout_ms
        client = line.client
        while client.nil? || client.closed?
          return if line.crashed? || Cluster.clock > deadline
          sleep 1.millisecond
          client = line.client
        end
        reply = client.call(request, forwarded: true, timeout: CALL_TIMEOUT).as(Hash(String, Value))
        case reply["status"]
        when "behind"
          client.call(Council.manifest_request(base), forwarded: true, timeout: CALL_TIMEOUT)
          reply = client.call(request, forwarded: true, timeout: CALL_TIMEOUT).as(Hash(String, Value))
        when "ahead"
          fetch(client)
        end
        reply
      rescue ex : IO::Error | ClientError
        Log.debug { "Asking #{id}: #{ex.message}" }
        nil
      end

      # Answers `cluster.prepare` and `cluster.accept`.
      def vote(request : Wire::Request) : Hash(String, Value)
        opts = check_recipient(request)
        epoch = opts["epoch"].as(Int64)
        ballot = Ballot.from_value(opts["ballot"])
        proposal = Manifest.decode(request.value.as(Bytes)) if request.op == "cluster.accept"
        @mutex.synchronize do
          current = @control.manifest
          return status("ahead") if epoch <= current.epoch
          return status("behind") if epoch > current.epoch + 1
          # Others may assume that this node has no say any more once its lease is over.
          return status("ineligible") unless @lease.valid?
          @vote.turn_to(epoch)
          if proposal
            return status("ineligible") unless current.voters.includes?(@id)
            replaced = Council.replaced(current, proposal)
            # Nothing else can be decided any more, even if the nodes that it replaces are back
            # by now. They must not get new permits again and again, or it never would be.
            if opts["bound"]? == true && ballot >= @vote.promised
              @vote.shun(replaced)
              @voted_at = Cluster.clock
            end
            wait = replaced.max_of? { |id| permit_left(id) } || 0_i64
            return status("early").merge!({"wait" => wait.as(Value)}) if wait > 0
            return outbid unless @vote.accept(ballot, proposal)
            @vote.shun(replaced)
            @voted_at = Cluster.clock
            status("ok")
          else
            seal = opts["seal"]? == true
            return status("ineligible") unless seal || current.voters.includes?(@id)
            return outbid unless @vote.prepare(ballot, seal)
            reply = status("ok")
            @vote.accepted.try do |accepted|
              reply["accepted"] = accepted.ballot.to_value
              reply["manifest"] = accepted.manifest.encode
            end
            reply
          end
        end
      end

      private def status(text : String) : Hash(String, Value)
        Hash(String, Value){"status" => text}
      end

      private def outbid : Hash(String, Value)
        status("outbid").merge!({"round" => @vote.promised.round.as(Value)})
      end

      # How long the last permit for a node is still good.
      private def permit_left(id : String) : Int64
        line = @lines[id]? || return 0_i64
        # One more, because the clock only counts whole milliseconds.
        Math.max(0_i64, line.granted_at + @permit_ms + 1 - Cluster.clock)
      end

      # The nodes that lose something by a change that they didn't ask for.
      def self.replaced(current : Manifest, proposal : Manifest) : Set(String)
        result = Set(String).new
        current.slots.each_with_index do |slot, id|
          primary = slot.primary || next
          result << primary unless proposal.slots[id].primary == primary
        end
        proposal.nodes.each do |id, node|
          result << id if node.suspended && !current.nodes[id]?.try(&.suspended)
        end
        result.delete(proposal.proposer)
        result
      end

      # Has to be called before the object store decides about `draft`, unless no majority is
      # left (`seal`). Returns once the nodes that lose something can't act any more.
      def end_permits(base : Manifest, draft : Manifest) : Nil
        # Those that are suspended already have lost their permits when that was decided.
        replaced = Council.replaced(base, draft).reject { |id| base.nodes[id]?.try(&.suspended) }
        return if replaced.empty?
        unless base.voters.includes?(@id)
          raise NoQuorum.new("Node #{@id} has no say at the moment, so it can't replace #{replaced.join(", ")}")
        end
        wait = @mutex.synchronize do
          @vote.turn_to(draft.epoch)
          @vote.shun(replaced)
          @voted_at = Cluster.clock
          replaced.max_of { |id| permit_left(id) }
        end
        sleep wait.milliseconds if wait > 0
      end

      # Makes sure that no majority can decide about the manifest after `base` any more, and that
      # nobody has permits from one. For that, so many voters have to agree, have withdrawn, or
      # are in `gone`, that the others aren't a majority. Returns what may have been decided
      # already.
      #
      # With `force`, those that can't be reached count, too. Durable writes are safe even if they are
      # still active, because these need the object store.
      def seal(base : Manifest, gone : Set(String), force : Bool = false) : Manifest?
        voters = base.voters
        needed = voters.size - majority(voters) + 1
        distant, near = voters.reject { |id| gone.includes?(id) }.partition { |id| id != @id && silent?(id) }
        withdrawn = distant.compact_map { |id| @withdrawals[id]? }.select { |withdrawal| withdrawal.epoch == base.epoch }
        needed -= voters.count { |id| gone.includes?(id) } + withdrawn.size
        needed = Math.min(needed, near.size) if force
        accepted = withdrawn.compact_map(&.accepted)
        5.times do |attempt|
          break if near.size < needed
          ballot = Ballot.new(@round.add(1) + 1, @id)
          poll = ask(near, near.size, base) { |id| prepare_request(id, base.epoch + 1, ballot, seal: true) }
          return if @control.manifest.epoch > base.epoch
          if poll.agreed.size >= needed
            sleep (@permit_ms + 1).milliseconds
            return (accepted + poll.agreed.compact_map { |reply| accepted(reply) }).max_by?(&.ballot).try(&.manifest)
          end
          back_off(attempt, poll)
        end
        raise NoQuorum.new("Some of the nodes #{voters.join(", ")} can't be reached, but may still be active")
      end

      # --- Spreading the word ---

      def self.manifest_request(manifest : Manifest) : Wire::Request
        Wire::Request.new("cluster.manifest", value: manifest.encode)
      end

      # Tells the other nodes about a manifest.
      def announce(manifest : Manifest) : Nil
        request = Council.manifest_request(manifest)
        @lines.each_value do |line|
          client = line.client || next
          @lane.start do
            client.send_no_reply(request.op, value: request.value, opts: request.opts)
          rescue IO::Error
            # It will ask when it is back.
          end
        end
      end
    end
  end
end
