require "../engine"
require "../engine_index"
require "../pubsub"
require "../fast_clock"
require "../process_memory"
require "../commands/dispatcher"
require "../storage/slot_store"
require "./control"
require "./council"
require "./disk_log"
require "./lease"
require "./planner"
require "./slot"
require "./replicator"
require "./deferred"

module Tremula
  module Cluster
    # One node of a cluster: its membership, its copies of slots, and everything that runs
    # in the background to keep them alive.
    #
    # The nodes decide among themselves who is what (`Council`), and the `Control` publishes
    # it. The primary of a slot applies all writes to a slot,
    # sends them to the replicas (`Replicator`), and copies them to the object store
    # (`Storage::SlotStore`), from where another node can load the slot if all copies in
    # memory are gone.
    class Node
      include Replicator::Host

      getter engine : Engine
      getter broker : SubscriptionBroker
      getter control : Control
      getter settings : Settings
      getter peers : PeerPool
      getter slots : Array(Slot)
      # The manifest that this node has put into effect.
      getter manifest : Manifest
      getter id : String
      getter? closed = false

      # The part of a log that is kept for replicas that were away for a moment.
      TAIL_BYTES = 64_i64 * 1024 * 1024
      # The writes that are kept may take a quarter of what the data may, but always this much.
      MIN_LOG_BYTES = 16_i64 * 1024 * 1024
      # How many slots change hands in one go.
      HANDOFFS       = 16
      SWEEP_INTERVAL = 100.milliseconds
      SWEEP_BATCH    = 500

      @lease : Lease
      @watch : LeaseWatch
      @council : Council
      @lane = Background::Lane.new("tremula-council")
      # Closed and replaced whenever there is a new manifest.
      @changed = Channel(Nil).new
      @store : Storage::SlotStore
      @disk : DiskLog?
      @replicators = Hash(String, Replicator).new
      @upstreams = Hash(String, Upstream).new
      @log_budget = LogBudget.new
      @max_log_bytes : Int64
      # The number of the latest segment, and which node it is of.
      @segments = 0_i64
      @segments_of = ""
      @adopting = Sync::Mutex.new(:reentrant)
      # Held while slots are given to other nodes.
      @managing = Sync::Mutex.new(:reentrant)
      @flushing = Sync::Mutex.new
      # Wakes the fiber that manages the slots.
      @news = Channel(Nil).new(1)
      @load_requests = Channel(Nil).new(1)
      @flush_requests = Channel(Nil).new(1)
      # Slots that stop accepting writes because they may have been handed over.
      @blocked = Array(Slot).new
      # The epoch after which it isn't known whether a change was published.
      @unsettled : Int64? = nil
      @leased_since = Int64::MAX
      @epoch = 0_i64
      @joined = false
      @incoming = Hash(Int32, {Int64, IO::Memory}).new
      @incoming_mutex = Sync::Mutex.new
      @touches = Channel(String).new(1024)
      @touching = Set(String).new
      @touching_mutex = Sync::Mutex.new
      @finished = Channel(Nil).new
      # Whether nothing can be passed on to other nodes any more.
      @stopped = false
      # Ids for writes that come without one, for each slot.
      @write_ids : Array(WriteIds)

      def initialize(
        @engine : Engine,
        @broker : SubscriptionBroker,
        @storage : Storage::ObjectStorage,
        @control : Control,
        @settings : Settings,
        @name : String,
        @host : String,
        @port : Int32,
        tls : Bool | OpenSSL::SSL::Context::Client = false,
        peer_secret : String? = nil,
      )
        @manifest = manifest = @control.manifest
        unless @engine.router.slot_count == manifest.slot_count
          raise ArgumentError.new("The cluster has #{manifest.slot_count} slots, but the engine was made for #{@engine.router.slot_count}")
        end
        Consistency.for_write(@settings.write_consistency)
        @id = NodeInfo.new_id(@name)
        limit = @engine.budget.limit
        @max_log_bytes = limit > 0 ? Math.min(@settings.max_log_bytes, Math.max(limit // 4, MIN_LOG_BYTES)) : @settings.max_log_bytes
        @lease = Lease.new(@storage, @id, manifest.lease_ttl_ms)
        @watch = LeaseWatch.new(@storage, manifest.lease_ttl_ms)
        @store = Storage::SlotStore.new(@storage)
        @peers = PeerPool.new(peer_secret || manifest.secret, tls)
        @council = Council.new(@id, @control, @lease, @peers, @lane)
        @disk = @settings.journal.try { |directory| DiskLog.new(directory, manifest.secret, @settings.journal_sync?, manifest.format, @settings.formats) }
        run = Random::Secure.hex(8)
        @write_ids = Array(WriteIds).new(manifest.slot_count) { WriteIds.new(run) }
        @slots = Array(Slot).new
        @dispatcher = Commands::Dispatcher.new(@engine, @broker)
        @engine.shards.each do |shard|
          pinned = Commands::Dispatcher.new(@engine.pinned(shard.id), @broker, manage_memory: false)
          slot = Slot.new(shard, pinned, @log_budget, -> { @council.certain? })
          shard.journal = Journal.new(self, slot)
          slot.classes = @settings.classes
          slot.plugins = manifest.plugins
          slot.on_lost = ->(lost : LostWrites) { keep_lost(lost) }
          @disk.try { |disk| slot.record_in(disk) }
          @slots << slot
        end
        @engine.evictor = Evictor.new(self)
        connect_council
      end

      private def connect_council : Nil
        @control.council = @council
        @council.slots = @slots
        @council.patient = recovery_wait > 0
        @council.max_outage = Math.min(@settings.store_timeout.total_milliseconds.to_i64, @manifest.lease_ttl_ms) // 2
        @council.store = @store
        @council.on_withdraw = -> { withdraw }
        @council.on_silent = ->(id : String) { @peers.drop(id) }
      end

      # Joins the cluster. Slots arrive afterwards.
      def start : Nil
        @control.on_install = -> { adopt }
        @control.on_unknown = ->(ex : Storage::FormatError) { give_up(ex) }
        @disk.try { |disk| recover_journal(disk) }
        persist("Joining the cluster") { join }
        spawn_loop("lease") { hold_lease }
        spawn_loop("management") { manage }
        spawn_loop("loading") { load_slots }
        spawn_loop("flush") { flush_regularly }
        spawn_loop("deadlines") { watch_writes }
        spawn_loop("packing") { pack_regularly }
        spawn_loop("checkpoint") { checkpoint_regularly }
        spawn_loop("sweep") { sweep }
        spawn_loop("touch") { forward_touches }
        spawn_loop("salvage") { return_lost_regularly }
        @disk.try { |disk| spawn_loop("journal") { write_journal(disk) } }
        spawn_loop("garbage collection") { collect_garbage }
        signal(@news)
      end

      # Tries until it works, because the object store may be away for a while.
      private def persist(what : String, & : ->) : Nil
        warned = false
        until @closed
          begin
            return yield
          rescue ex : Lease::Revoked | Storage::FormatError
            raise ex
          rescue ex
            raise ex if @closed
            Log.warn { "#{what}: #{ex.message}. Trying again" } unless warned
            warned = true
            pause(@settings.poll_interval)
          end
        end
        raise Error.new("The node was closed before it could join the cluster")
      end

      # Called once if the node can't go on.
      property on_give_up : Proc(Storage::FormatError, Nil)?
      @given_up = Atomic(Bool).new(false)

      # There is something from a newer version. Going on could mean to leave out a write, or to write over what
      # others need, so this node stops as if it had crashed. Others have what it had, or its journal does.
      private def give_up(ex : Storage::FormatError) : Nil
        return if @closed || @given_up.swap(true)
        Log.fatal { "This node can't go on: #{ex.message}" }
        @on_give_up.try(&.call(ex))
      end

      # Repeats the block until the node is closed. The block has to wait for something.
      private def spawn_loop(name : String, &block : -> Nil) : Nil
        Background.start("tremula #{name}") do
          until @closed
            begin
              block.call
            rescue ex
              break if @closed
              @control.note(ex)
              Log.warn { "Cluster #{name}: #{ex.message}" }
              pause(200.milliseconds)
            end
          end
        end
      end

      # Sleeps, but not past the end of the node.
      private def pause(span : Time::Span) : Nil
        select
        when @finished.receive?
        when timeout(span)
        end
      end

      private def signal(channel : Channel(Nil)) : Nil
        select
        when channel.send(nil)
        else
        end
      rescue Channel::ClosedError
      end

      private def await(channel : Channel(Nil), span : Time::Span) : Nil
        select
        when channel.receive?
        when @finished.receive?
        when timeout(span)
        end
      end

      # --- Membership ---

      # Registers this run of the node.
      private def join : Nil
        @lease.renew { }
        manifest = join_manifest
        @leased_since = Cluster.clock
        @joined = true
        Log.info { "Joined the cluster as #{@id}, with #{manifest.nodes.size - 1} other nodes" }
        adopt
      end

      private def join_manifest : Manifest
        info = NodeInfo.new(@id, @name, @host, @port, journal: !@disk.nil?, formats: @settings.formats, tls_name: @settings.tls_name)
        change = ->(draft : Manifest) do
          # It may have changed since this node was started.
          @settings.check_format(draft.format)
          draft.nodes[@id] = info
          draft.plugins = @settings.classes.update(draft.plugins)
          @settings.replication_factor.try { |factor| draft.replication_factor = factor }
          Planner.place(draft)
          true
        end
        waiting = false
        until @closed
          begin
            return @control.update { |draft| change.call(draft) }
          rescue ex : Control::UnknownOutcome
            # Doing it once more does no harm.
            Log.warn { "Joining the cluster: #{ex.message}" }
            @lease.renew { }
          rescue ex : NoQuorum
            Log.warn { "#{ex.message}. Waiting for them or their leases" } unless waiting
            waiting = true
            @lease.renew { }
            known = @control.relist
            nodes = known.nodes.keys
            @watch.observe(nodes)
            needed = await_journals(known, nodes)
            gone = nodes.select { |id| @watch.revoke(id, longer: needed.includes?(id) ? recovery_wait : 0_i64) }.to_set
            begin
              manifest = @control.arbitrate(gone) { |draft| change.call(draft) } unless gone.empty?
              return manifest if manifest && manifest.nodes.has_key?(@id)
            rescue NoQuorum
              # The others may be back, or need more time.
            end
            # Someone else may have joined first. In that case, it works the next time.
            pause(Math.min(@settings.poll_interval, JOIN_INTERVAL))
          end
        end
        raise Error.new("The node was closed before it could join the cluster")
      end

      # How soon a node tries again to join a cluster whose nodes don't respond.
      JOIN_INTERVAL = 200.milliseconds

      private def hold_lease : Nil
        pause((@manifest.lease_ttl_ms / 3).milliseconds)
        return if @closed
        begin
          lapsed = !@lease.valid?
          @lease.renew do
            # The node was unable to renew in time. Someone may have taken over.
            unless @control.relist.nodes.has_key?(@id)
              raise Lease::Revoked.new("Node #{@id} was removed from the cluster")
            end
            signal(@news)
          end
          @leased_since = Cluster.clock if lapsed
        rescue ex : Lease::Revoked
          Log.error { "#{ex.message}. Joining again without the data in memory" }
          rejoin
        rescue ex
          @control.note(ex)
          Log.warn { "Renewing the lease of #{@id}: #{ex.message}" }
        end
      end

      # Starts over as a new node.
      private def rejoin : Nil
        @lease.abandon
        @council.close
        @joined = false
        @adopting.synchronize do
          @id = NodeInfo.new_id(@name)
          @lease = Lease.new(@storage, @id, @manifest.lease_ttl_ms)
          @epoch = 0_i64
          @unsettled = nil
          @blocked.clear
          @replicators.each_value(&.close)
          @replicators = Hash(String, Replicator).new
          @slots.each { |slot| release(slot) }
          @disk.try(&.rename(@id))
        end
        until @closed || @joined
          begin
            @control.reload
            @council.close
            @council = Council.new(@id, @control, @lease, @peers, @lane)
            connect_council
            join
          rescue ex
            @control.note(ex)
            Log.warn { "Joining the cluster again: #{ex.message}" }
            pause(1.second)
          end
        end
      end

      # Whether the node is part of the cluster and has loaded all its slots.
      def ready? : Bool
        @joined && @council.certain? && @slots.none?(&.role.loading?)
      end

      # How often this node has found something in the object store to be damaged.
      def damaged_objects : Int64
        @storage.damaged
      end

      def storage : Storage::ObjectStorage
        @storage
      end

      # How many failed nodes this one has replaced by others.
      def failovers : Int64
        @control.failovers.value
      end

      # Changes how this node connects to others from now on.
      def peer_access(secret : String, tls : Bool | OpenSSL::SSL::Context::Client) : Nil
        @peers.access(secret, tls)
      end

      # Whether this node would currently be allowed to act as a primary.
      def leased? : Bool
        @lease.valid?
      end

      # Has the others look after a node that a request couldn't be sent to.
      def suspect(id : String) : Nil
        @council.suspect(id)
      end

      # --- Putting manifests into effect ---

      private def adopt : Nil
        @adopting.synchronize do
          manifest = @control.manifest
          @council.adopt(manifest)
          return if manifest.epoch <= @epoch || !@joined
          previous = @manifest
          @manifest = manifest
          @storage.format = manifest.format
          @disk.try(&.format = manifest.format)
          @engine.router.rules = manifest.rules unless @engine.router.rules == manifest.rules
          @peers.keep_only(manifest.nodes.keys)
          @upstreams.select! { |id, _| manifest.nodes.has_key?(id) }

          unless manifest.plugins == previous.plugins
            # Before this node becomes the primary of anything because of the same manifest.
            @slots.each(&.plugins = manifest.plugins)
            compare_plugins(manifest.plugins)
          end
          manifest.slots.each_with_index { |assignment, id| assign(@slots[id], assignment) }
          @engine.sync_indexes(manifest.indexes.map { |index| {index.name, index.prefix, index.field} })
          @epoch = manifest.epoch
          @council.in_effect(manifest.epoch)
          update_replicators
          # Requests that are still waiting for a node that is gone go to another one.
          manifest.nodes.each_value do |node|
            @peers.drop(node.id) if node.suspended && !previous.nodes[node.id]?.try(&.suspended)
          end
          # Writes that waited for a replica may depend on the object store now.
          signal(@flush_requests)
          # There may be something to do for this node now, such as filling a node that joined.
          signal(@news)
          changed, @changed = @changed, Channel(Nil).new
          changed.close
        end
      end

      # Two versions of a gate can disagree, and which one is asked depends on who the primary is.
      private def compare_plugins(plugins : Array(Objects::Plugin)) : Nil
        own = @settings.classes.plugins.to_h { |plugin| {plugin.key, plugin} }
        plugins.each do |plugin|
          mine = own[plugin.key]? || next
          next if mine == plugin
          Log.warn { "Another node has a different #{plugin.name} for #{plugin.pattern}: its component, settings, mode, or limits. All nodes should have the same" }
        end
      end

      # Sleeps, but not past the next change of the manifest.
      private def await_change(span : Time::Span) : Nil
        changed = @changed
        select
        when changed.receive?
        when timeout(span)
        end
      end

      private def assign(slot : Slot, assignment : Assignment) : Nil
        led = slot.role.primary?
        if assignment.primary == @id
          current = (slot.role.primary? || slot.role.loading?) && slot.term == assignment.term
          unless current || (!assignment.from_storage? && slot.take_over(assignment.term))
            Log.error { "Slot #{slot.id} should be here, but isn't. Loading it from the object store" } unless assignment.from_storage?
            slot.start_loading(assignment.term)
            @data_dropped.set(true)
            signal(@load_requests)
          end
          configure(slot, assignment)
        elsif assignment.holds?(@id)
          slot.follow(assignment.term, assignment.held_since(@id))
        else
          release(slot)
        end
        # Changes to the slot are announced by its new primary from now on.
        if led && !slot.role.primary?
          @broker.end_subscriptions("moved") { |path| slot_of(path) == slot.id }
        end
      end

      # Tells the primary of a slot what replicas it has.
      private def configure(slot : Slot, assignment : Assignment) : Nil
        # Nothing waits for a node that doesn't respond. When it is back, it starts over.
        learners = assignment.learners.reject { |id| @manifest.nodes[id]?.try(&.suspended) }
        slot.replicas(assignment.in_sync, learners, assignment.backups, assignment.held_since)
      end

      private def release(slot : Slot) : Nil
        return if slot.role.none?
        slot.leave
        @data_dropped.set(true)
        @engine.indexes.all.each(&.clear(slot.id))
      end

      private def update_replicators : Nil
        wanted = Set(String).new
        @manifest.slots.each { |assignment| wanted.concat(assignment.replicas) if assignment.primary == @id }
        # Other fibers go through these without a lock, so the hash is never changed in place.
        replicators = @replicators.dup
        # A node that hangs would hold up its replicator for a while after it is back.
        wanted.reject! { |id| @manifest.nodes[id]?.try(&.suspended) }
        replicators.reject! do |id, replicator|
          next false if wanted.includes?(id)
          replicator.close
          true
        end
        wanted.each do |id|
          next if replicators.has_key?(id)
          node = @manifest.nodes[id]? || next
          replicators[id] = Replicator.new(@id, node, @slots, @peers, @settings, self)
        end
        @replicators = replicators
        # New replicas shouldn't have to wait for a heartbeat.
        wake_replicators
      end

      # :nodoc:
      def standing : {Int64, Bool}
        {@epoch, @council.certain? && @blocked.empty? && @unsettled.nil?}
      end

      # :nodoc:
      def current_manifest : Wire::Request
        Council.manifest_request(@manifest)
      end

      # :nodoc:
      def outdated : Nil
        signal(@news)
      end

      # :nodoc:
      def caught_up : Nil
        signal(@news)
      end

      # :nodoc:
      def spare?(slot : Slot, node : String) : Bool
        manifest = @manifest
        assignment = manifest.slots[slot.id]
        assignment.backups.includes?(node) && assignment.learners.any? { |id| manifest.nodes[id]?.try(&.suspended) }
      end

      private def wake_replicators : Nil
        @replicators.each_value(&.wake)
      end

      private def slot_of(path : String) : Int32?
        @engine.router.route(@engine.parse_path(path)).slot
      rescue Pathological::Error | ClientError
        nil
      end

      # --- Managing slots ---

      # Whether writes already wait for a learner that isn't quite there yet. That takes one more
      # message.
      @joining = false
      JOINING_INTERVAL = 10.milliseconds

      private def manage : Nil
        await(@news, @joining ? JOINING_INTERVAL : @settings.poll_interval)
        @managing.synchronize { manage_slots }
      end

      private def manage_slots : Nil
        return if @closed || !@joined
        @control.refresh
        adopt
        settle
        return unless @lease.valid?
        bury_dead_nodes
        balance
        hand_off
      end

      # Publishes a change, puts it into effect, and tells the others.
      private def change(once : Bool = false, & : Manifest -> Bool) : Nil
        before = @control.manifest.epoch
        begin
          @control.update(once) { |draft| yield draft }
        rescue ex : Control::UnknownOutcome
          @unsettled = before
          raise ex
        end
        adopt
      end

      # Finds out whether a change was published after all. Once any other change has been,
      # it can't be any more.
      private def settle : Nil
        return unless @unsettled || !@blocked.empty?
        change { true } if @unsettled
        @unsettled = nil
        @blocked.each(&.unblock)
        @blocked.clear
      end

      private def bury_dead_nodes : Nil
        @watch.observe(@manifest.nodes.keys)
        ended = @manifest.nodes.values.select { |node| node.id != @id && @council.unreachable?(node.id) && @watch.ended?(node.id) }.map(&.id)
        # After an outage of the object store, everybody gets the time to come back.
        patient = Cluster.clock - @leased_since < @manifest.lease_ttl_ms * 3 // 2
        return if patient && ended.empty?
        alive, expired = @manifest.nodes.keys.partition { |id| id == @id || !(ended.includes?(id) || (!patient && @watch.expired?(id))) }
        # One node is enough to take care of this.
        return unless alive.reject { |id| @council.unreachable?(id) }.min? == @id

        needed = await_journals(@manifest, @manifest.nodes.keys.select { |id| id != @id && @council.unreachable?(id) })
        dead = expired.select { |id| @watch.revoke(id, longer: needed.includes?(id) ? recovery_wait : 0_i64) }.to_set
        homeless = @manifest.slots.any?(&.primary.nil?)
        return if dead.empty? && !homeless
        dead.each { |id| Log.warn { "Node #{id} is gone. Its slots are given to others" } }
        begin
          change { |draft| Planner.bury(draft, dead) || Planner.place(draft) }
        rescue NoQuorum
          @control.arbitrate(dead) { |draft| Planner.place(draft) }
        end
      end

      # The nodes among those that are `down` that others shouldn't go on without for a while: they
      # have the latest writes of some slots in their journals, and nobody else has them.
      private def await_journals(manifest : Manifest, down : Array(String)) : Set(String)
        silent = down.to_set
        silent.reject! { |id| @watch.returned?(id) }
        needed = Set(String).new
        manifest.slots.each do |slot|
          holders = [slot.primary].compact + slot.in_sync + slot.backups
          next unless holders.all? { |id| silent.includes?(id) }
          holders.each { |id| needed << id if manifest.nodes[id]?.try(&.journal) }
        end
        late = needed.select { |id| @watch.expired?(id) }.to_set
        unless late.empty? || late.subset_of?(@awaited)
          Log.warn { "Nobody but #{late.join(", ")} has the latest writes of some slots. Waiting for #{late.size == 1 ? "it" : "one of them"} to be started again, but no longer than #{@settings.recovery_wait}" }
        end
        @awaited = late
        needed
      end

      # Those among them whose leases are over.
      @awaited = Set(String).new

      private def recovery_wait : Int64
        @settings.recovery_wait.total_milliseconds.to_i64
      end

      # Adds, promotes, and drops replicas of the slots that this node is the primary of.
      private def balance : Nil
        me = @id
        ready = Set(Planner::Copy).new
        lagging = Set(Planner::Copy).new
        manifest = @manifest
        @joining = false
        manifest.slots.each_with_index do |assignment, id|
          next unless assignment.primary == me && @slots[id].role.primary?
          assignment.learners.each do |node|
            if silent?(node)
              @slots[id].unjoin(node)
              signal(@flush_requests) if @slots[id].alone?
            elsif @slots[id].join(node, assignment.held_since(node))
              ready << Planner::Copy.new(id, node)
            elsif @slots[id].joining?(node)
              @joining = true
            end
          end
          assignment.in_sync.each { |node| lagging << Planner::Copy.new(id, node) if silent?(node) }
        end
        apart = @council.apart
        return unless Planner.adjust(manifest.copy, me, ready, lagging, apart)
        change do |draft|
          Planner.adjust(draft, me, Planner.still_ready(ready, manifest, draft), lagging, apart)
        end
        signal(@news)
      end

      private def silent?(node : String) : Bool
        replicator = @replicators[node]? || return true
        replicator.silence > @settings.replica_timeout
      end

      # Makes in-sync replicas the primaries of some slots, so that each node has its share.
      private def hand_off : Nil
        copies = Planner.handoffs(@manifest, @id, HANDOFFS).select { |copy| @slots[copy.slot].role.primary? }
        return if copies.empty?
        transfer(copies)
        signal(@news)
      end

      private def transfer(copies : Array(Planner::Copy)) : Nil
        me = @id
        change(once: true) do |draft|
          copies = copies.select do |copy|
            assignment = draft.slots[copy.slot]
            assignment.primary == me && assignment.in_sync.includes?(copy.node)
          end
          # Writes have to wait from here on, but only until the nodes have voted.
          complete = stop_writes(copies)
          complete.each { |copy| draft.slots[copy.slot].promote(copy.node, keep_old: true) }
          !complete.empty?
        end
      ensure
        settle
      end

      # Blocks the slots, and returns the copies that have everything then.
      private def stop_writes(copies : Array(Planner::Copy)) : Array(Planner::Copy)
        last = copies.map do |copy|
          slot = @slots[copy.slot]
          # Only from now on, replicas can't be sure any more to know everything.
          @blocked << slot
          slot.block
        end
        wake_replicators
        deadline = Cluster.clock + @manifest.failover_ms
        copies.zip(last).select do |copy, seq|
          next false if seq.nil?
          until complete = (@slots[copy.slot].acked(copy.node) || -1_i64) >= seq
            break if Cluster.clock > deadline || @manifest.nodes[copy.node]?.try(&.suspended) != false
            sleep 1.millisecond
          end
          complete
        end.map(&.[0])
      end

      # --- Loading from the object store ---

      private def load_slots : Nil
        await(@load_requests, @settings.poll_interval)
        load_assigned
      end

      # Loads all slots that this node has just become the primary of.
      private def load_assigned : Nil
        loading = Hash(Int32, Int64).new
        @slots.each { |slot| loading[slot.id] = slot.term if slot.role.loading? }
        return if loading.empty?

        started = Cluster.clock
        entries = 0
        # Nodes that were taken over from may not know that yet, and must not confirm writes
        # any more that wouldn't be found here.
        manifest = @control.manifest
        manifest.nodes.each_value { |node| @store.fence(node.id) if node.suspended && node.id != @id }
        @store.recover(loading.keys.to_set) do |id, recovered|
          slot = @slots[id]
          loaded = slot.finish_loading(loading[id]) do
            if raw = recovered.raw_state
              slot.load_cbor(raw) { |root| @engine.owner_roots(root) }
            elsif !recovered.state.nil?
              slot.load(recovered.state) { |root| @engine.owner_roots(root) }
            end
            slot.log.reset(recovered.seq, recovered.term)
            recovered.entries.each { |entry| slot.repeat(entry) }
            @engine.rebuild_indexes(slot.shard, FastClock.now)
            recovered.certain
          end
          next unless loaded
          entries += recovered.entries.size
          assignment = @manifest.slots[id]
          configure(slot, assignment) if assignment.primary == @id && assignment.term == slot.term
        end
        Log.info { "Loaded #{loading.size} slots and #{entries} later writes in #{Cluster.clock - started} ms" }
        wake_replicators
        signal(@news)
      end

      # --- Saving to the object store ---

      private def flush_regularly : Nil
        await(@flush_requests, 1.second)
        # New writes don't have to ask while this goes on anyway.
        @flush_requested.set(true)
        gap = MIN_FLUSH_GAP
        loop do
          before = @segments
          flush
          trim
          break if @closed || !@lease.valid?
          if @slots.any?(&.awaits_store?)
            # Whoever waits for this has the replicas confirm the write in the meantime.
            sleep MIN_FLUSH_GAP
          elsif @slots.any?(&.unsaved?)
            # What came up during an upload shares the next one. If there was nothing to upload yet, the
            # replicas will confirm the writes in a moment.
            gap = @segments == before ? Math.min(gap * 2, @settings.flush_interval) : @settings.flush_interval
            await(@flush_requests, gap)
          else
            gap = MIN_FLUSH_GAP
            @flush_requested.set(false)
            break if @slots.none?(&.unsaved?)
            @flush_requested.set(true)
          end
        end
      ensure
        @flush_requested.set(false)
        trim
      end

      MIN_FLUSH_GAP = 1.millisecond
      # Whether the next upload comes without another request.
      @flush_requested = Atomic(Bool).new(false)
      # Whether the data of slots was removed since the memory of that was last given back.
      @data_dropped = Atomic(Bool).new(false)

      # Uploads what has just been written as soon as possible.
      @[AlwaysInline]
      private def flush_soon : Nil
        return if @flush_requested.get(:relaxed) || @flush_requested.swap(true)
        signal(@flush_requests)
      end

      TRIM_INTERVAL_MS = 200
      @trimmed_at = 0_i64

      # Lets go of what the object store has.
      private def trim : Nil
        now = Cluster.clock
        return if now - @trimmed_at < TRIM_INTERVAL_MS && @log_budget.used <= @max_log_bytes
        @trimmed_at = now
        trim_logs
        @disk.try { |disk| trim_journal(disk) }
      end

      # From this many new segments on, they are packed.
      PACK_SIZE = 64
      # Up to which segment of which node that has been done.
      @packed = {"", 0_i64}

      # Keeps the number of objects in the object store low.
      private def pack_regularly : Nil
        pause(1.second)
        return if @closed || !@lease.valid?
        node = @id
        packed = @packed[0] == node ? @packed[1] : 0_i64
        return if @segments_of != node || @segments - packed <= PACK_SIZE
        @packed = {node, @store.pack(node, packed)}
      end

      # Writes the next segment. Only called with `@flushing`. The number is only used up once that has
      # worked, because a gap would keep others from fencing off this node.
      private def write_next(node : String, & : Int64 -> Bool) : Bool
        number = (@segments_of == node ? @segments : 0_i64) + 1
        written = yield number
        @segments, @segments_of = number, node
        written
      end

      MAX_SEGMENT_BYTES = 4_i64 * 1024 * 1024

      # Writes everything to the object store that all replicas have, or, with `all`, also what
      # they don't have.
      def flush(all : Bool = false) : Nil
        @flushing.synchronize do
          epoch = @epoch
          loop do
            return unless @lease.valid?
            node = @id
            sections, more = collect_sections(all)
            return note_settled(epoch) if sections.empty?
            return fenced(node) unless write_next(node) { |number| @store.write_segment(node, number, sections) }
            # Otherwise, someone else may have loaded the slots before this was there.
            return unless @lease.valid? && node == @id
            sections.each { |section| @slots[section.slot].stored!(section.term, section.last, settled: !all) }
            return note_settled(epoch) unless more
          end
        end
      end

      private def note_settled(epoch : Int64) : Nil
        @council.settled(epoch) if @slots.none? { |slot| slot.role.primary? && slot.snapshot_needed? }
      end

      # Another node has taken over from this one, and has already loaded its slots.
      private def fenced(node : String) : Nil
        @control.relist
        adopt
        @segments, @segments_of = @store.last_segment(node), node
      end

      # Stops, so that others can go on. Everything is in the object store after that, and says so.
      private def withdraw : Nil
        epoch = @manifest.epoch
        @slots.each { |slot| checkpoint(slot, @manifest.failover_ms) if slot.role.primary? && slot.snapshot_needed? }
        # There are no more writes from here on, until there is another manifest.
        statement = @council.retire(epoch)
        flush(all: true)
        @flushing.synchronize do
          # If replicas elsewhere lack something, it isn't confirmed.
          if @slots.any? { |slot| slot.role.loading? || (slot.role.primary? && (slot.stored < slot.committed || slot.snapshot_needed?)) }
            raise Error.new("Not everything could be stored")
          end
          node = @id
          loop do
            # There is a new decision to follow, and maybe another reason to stop.
            raise Error.new("There is a newer manifest than #{epoch}") unless @manifest.epoch == epoch && node == @id
            break if write_next(node) { |number| @store.write_withdrawal(node, number, statement) }
            # Someone has taken over other slots, and still has to know this.
            fenced(node)
          end
          @council.stated(epoch)
        end
      end

      private def collect_sections(all : Bool) : {Array(Storage::SlotStore::Section), Bool}
        sections = Array(Storage::SlotStore::Section).new
        budget = MAX_SEGMENT_BYTES
        @slots.each do |slot|
          next unless slot.role.primary? && ((all ? slot.log.last_seq : slot.committed) > slot.stored || !slot.announced?)
          return {sections, true} if budget <= 0
          slot.synchronize do
            next unless slot.role.primary?
            entries = slot.log.after(slot.stored, all ? slot.log.last_seq : Math.max(slot.stored, slot.committed), budget)
            # If the log doesn't reach back that far, only a snapshot helps.
            next if entries.nil? && slot.announced?
            entries ||= Array(Entry).new
            entries.each { |entry| budget -= entry.bytes }
            sections << Storage::SlotStore::Section.new(slot.id, slot.term, slot.base, slot.stored + 1, entries)
          end
        end
        {sections, budget <= 0}
      end

      private def trim_logs : Nil
        keep = Math.min(TAIL_BYTES, @max_log_bytes // 4) // @slots.size
        @slots.each { |slot| slot.trim(keep) if slot.log.bytes > keep }
        return if @log_budget.used <= @max_log_bytes
        # Slow replicas may not use up the memory. What the object store doesn't have yet stays, and
        # new writes wait for that (`crowded?`).
        @slots.sort_by { |slot| -slot.log.bytes }.each do |slot|
          break if @log_budget.used <= @max_log_bytes
          slot.trim(0_i64, force: true)
        end
      end

      # Whether there are too many writes that the object store doesn't have.
      private def crowded? : Bool
        return false if @log_budget.used <= @max_log_bytes
        # Maybe some of them just haven't been dropped yet.
        signal(@flush_requests)
        true
      end

      # A slot is saved as a whole once its log has grown larger than this and the slot.
      CHECKPOINT_BYTES = 4_i64 * 1024 * 1024

      private def checkpoint_regularly : Nil
        pause(Math.min(1.second, @settings.checkpoint_interval))
        ProcessMemory.release if @data_dropped.swap(false)
        interval = @settings.checkpoint_interval.total_milliseconds.to_i64
        @slots.each do |slot|
          return if @closed
          next unless slot.role.primary?
          unsaved = slot.log.last_seq > (slot.snapshot || 0_i64)
          due = Cluster.clock - slot.snapshot_at > interval
          if slot.snapshot_needed? || (unsaved && (due || slot.logged > Math.max(CHECKPOINT_BYTES, slot.shard.used_bytes)))
            checkpoint(slot)
          end
        end
      end

      # Writes a snapshot of the slot. Returns false if that isn't possible at the moment.
      private def checkpoint(slot : Slot, patience_ms : Int64 = 10_000_i64, repair : Bool = false) : Bool
        snapshot = Storage::Envelope.buffer(slot.snapshot_bytes.to_i64 * 9 // 8)
        term, base, seq = slot.synchronize do
          return false unless slot.role.primary?
          Wire::Codec.write_head(snapshot, Wire::Codec::MAJOR_ARRAY, 2_u64)
          Wire::Codec.encode_value(slot.log.last_term, snapshot)
          dumped_seq, _ = slot.dump_cbor(snapshot)
          {slot.term, slot.base, dumped_seq}
        end
        # What replicas don't have yet may not become part of the slot after all.
        deadline = Cluster.clock + patience_ms
        until slot.committed >= seq
          return false if Cluster.clock > deadline || !slot.role.primary? || slot.term != term
          sleep 5.milliseconds
        end
        return false unless @lease.valid?
        slot.snapshot_bytes = @store.write_snapshot_buffer(slot.id, term, seq, base, snapshot, repair)
        return false unless @lease.valid? && (slot.stored >= seq || unfenced?)
        slot.snapshot!(term, seq)
        true
      end

      # Whether everything that this node has written until now is found by others.
      private def unfenced? : Bool
        @flushing.synchronize do
          node = @id
          # The last thing in the object store has to be that it has stopped.
          return false if @council.withdrawn?
          return true if write_next(node) { |number| @store.write_segment(node, number, Array(Storage::SlotStore::Section).new) }
          fenced(node)
          false
        end
      end

      # Writes snapshots of all slots this node is the primary of, unless there are
      # current ones. Returns how many slots are saved. With `repair`, those that are there are
      # checked, and nothing that this node wrote before is needed afterwards.
      def checkpoint_all(repair : Bool = false) : Int64
        saved = 0_i64
        @slots.each do |slot|
          next unless slot.role.primary?
          current = slot.synchronize { (slot.snapshot == slot.log.last_seq && !repair) || slot.log.last_seq == 0 }
          saved += 1 if current || checkpoint(slot, repair: repair)
        end
        # The latest segment always stays, so there has to be another one.
        unfenced? if repair && saved > 0
        saved
      end

      private def collect_garbage : Nil
        pause((@settings.checkpoint_interval / 2).clamp(1.second, 5.minutes))
        return if @closed || !@lease.valid? || @manifest.nodes.keys.min != @id
        @store.collect_garbage(@manifest.nodes.keys) { @control.relist.slots.map(&.term) }
        @control.prune
        @watch.prune(@control.manifest.nodes.keys)
      end

      # --- Expiry ---

      private def sweep : Nil
        pause(SWEEP_INTERVAL)
        now = FastClock.now
        changed = false
        @slots.each do |slot|
          next unless slot.role.primary? && (slot.shard.expiry_heap_size > 0 || slot.overdue?)
          freed = Array(String).new
          changed = true if slot.sweep(now, SWEEP_BATCH) { |path| freed << path }
          freed.each do |path|
            @engine.maintain_indexes_for(path, now)
            @broker.publish_mutation(path, "expired") if @broker.subscription_count > 0
          end
        end
        return unless changed
        wake_replicators
        flush_soon
      end

      # Restarts idle expiries as soon as a read calls for it.
      private class Journal < Shard::Journal
        def initialize(@node : Node, @slot : Slot)
        end

        def touched(path : String, now : Time) : Nil
          if @slot.writable?
            @slot.write(Wire::Request.new("touch", path).by(Wire::Request::Caller::INTERNAL), now, announce: false)
          elsif @slot.role.replica?
            @node.touch_later(path)
          end
        end
      end

      # Has the primary restart the idle expiry of something that was read here.
      def touch_later(path : String) : Nil
        return unless @touching_mutex.synchronize { @touching.size < MAX_TOUCHING && @touching.add?(path) }
        select
        when @touches.send(path)
        else
          @touching_mutex.synchronize { @touching.delete(path) }
        end
      end

      # More than this isn't worth the memory while their primaries can't be reached.
      MAX_TOUCHING = 10_000

      private def forward_touches : Nil
        select
        when @finished.receive?
          return
        when path = @touches.receive
          touch = Wire::Request.new("touch", path, opts: Hash(String, Value){"consistency" => "eventual"}).by(Wire::Request::Caller::INTERNAL)
          # The others don't have to wait for this one.
          Deferred.blocking do
            response = execute(touch)
            response.is_a?(Deferred) ? response.resolve : response
          end.start { @touching_mutex.synchronize { @touching.delete(path) } }
        end
      end

      # --- Eviction ---

      private class Evictor < Engine::Evictor
        def initialize(@node : Node)
        end

        # Replicas have what their primary has.
        def evictable?(shard : Shard) : Bool
          @node.slots[shard.id].writable?
        end

        def evict(shard : Shard, path : Shard::Path) : Bool
          @node.slots[shard.id].write(Wire::Request.new("del", Paths.join(path)).by(Wire::Request::Caller::INTERNAL), FastClock.now).changed
        end
      end

      # --- Leaving ---

      # Has a node, by default this one, give away its slots. It stays in the cluster.
      def drain(name : String? = nil) : Nil
        id = @manifest.nodes.each_value.find { |node| name ? (node.name == name || node.id == name) : node.id == @id }.try(&.id)
        raise ClientError.new("BADREQUEST", "There is no node #{name.inspect}") unless id
        if @manifest.nodes.each_value.none? { |node| node.id != id && !node.leaving }
          raise ClientError.new("ERR", "There is no other node that could take the slots")
        end
        change do |draft|
          node = draft.nodes[id]?
          next false if node.nil? || node.leaving
          draft.nodes[id] = node.copy_with(leaving: true)
          true
        end
      end

      # Lets the cluster use the newest format that all its nodes know. After that, older versions can't
      # join any more. Returns the format.
      def upgrade : Int32
        change do |draft|
          newest = draft.nodes.each_value.min_of(&.formats.end)
          next false if newest <= draft.format
          draft.format = newest
          true
        end
        @manifest.format
      end

      # The nodes that keep the cluster from using a newer format: those with an older version, even if they are
      # down at the moment.
      def outdated_nodes : Array(NodeInfo)
        @manifest.nodes.each_value.select { |node| node.formats.end < @settings.formats.end }.to_a
      end

      # Whether this node has given away all its slots, or nobody is left to take them, because all nodes are
      # being stopped.
      def drained? : Bool
        manifest = @manifest
        manifest.slots.none?(&.holds?(@id)) || manifest.nodes.each_value.none? { |node| node.id != @id && !node.leaving && !node.suspended }
      end

      # Leaves the cluster in an orderly way: in-sync replicas take over at once, and what
      # has no replica is in the object store.
      def close : Nil
        return if @closed
        @closed = true
        @finished.close
        handed_over = false
        begin
          if @joined && @lease.valid?
            resign
            handed_over = return_the_rest
          end
        rescue ex
          # The others find out when the lease runs out.
          Log.error { "Leaving the cluster: #{ex.message}" }
        end
        @lease.abandon
        stop
        unless handed_over || !lost_writes?
          count = @lost_mutex.synchronize { @lost.sum(&.entries.size) }
          Log.error { "#{count} writes that only this node has couldn't be given to anyone. #{@disk ? "They stay in the journal until the node is started again" : "They are lost"}" }
        end
        @disk.try(&.close(remove: handed_over))
      end

      # Makes sure that others have what this node had as a replica until it left. Returns whether
      # nothing is left.
      private def return_the_rest : Bool
        deadline = Cluster.clock + HAND_OVER_MS
        until return_lost
          return false if Cluster.clock > deadline || @manifest.nodes.empty?
          sleep 5.milliseconds
        end
        true
      end

      private def stop : Nil
        @stopped = true
        @council.close
        @slots.each(&.resign)
        @replicators.each_value(&.close)
        @peers.close_all
      end

      # Stops without telling anybody, as if the process had been killed.
      def abort : Nil
        @closed = true
        @finished.close
        @lease.abandon
        @disk.try(&.close)
        stop
      end

      private def resign : Nil
        deadline = Cluster.clock + HAND_OVER_MS
        # Nothing else may change what this node has from here on.
        @managing.synchronize do
          until sign_off(Cluster.clock > deadline)
            raise Error.new("There are still writes that aren't stored") if Cluster.clock > deadline + HAND_OVER_MS
            sleep 5.milliseconds
          end
        end
        # The others are told by other fibers.
        sleep 20.milliseconds
        @lease.release
        pass_on_writes
      end

      # Saves everything and leaves the cluster. Returns false if that has to be tried again,
      # because this node has been given more slots in the meantime, or is about to be. With
      # `urgent`, it doesn't wait for the latter.
      private def sign_off(urgent : Bool) : Bool
        @control.refresh
        adopt
        load_assigned
        # Nobody else has these. This node may be the primary they are for, which doesn't take
        # them any more once its slots are blocked.
        @slots.each(&.unblock)
        return false unless return_lost || urgent
        # Most of it can be saved while there are still writes, which have to wait after that.
        flush
        last = @slots.map(&.block)
        wake_replicators
        deadline = Cluster.clock + @settings.replica_timeout.total_milliseconds.to_i64
        @slots.zip(last) do |slot, seq|
          until seq.nil? || slot.committed >= seq || Cluster.clock > deadline
            sleep 1.millisecond
          end
        end
        flush
        return false if @slots.any? { |slot| slot.role.primary? && slot.stored < slot.committed }
        # A copy may have been dropped in the meantime.
        return false if lost_writes? && !urgent

        me = @id
        ready = false
        @control.update do |draft|
          ready = draft.slots.each_with_index.all? do |assignment, id|
            if assignment.primary == me
              @slots[id].role.primary? && @slots[id].term == assignment.term
            else
              # Someone has to take over from a node that fails before its replica may go.
              urgent || !assignment.holds?(me) || !assignment.primary.try { |primary| @council.silent?(primary) }
            end
          end
          leave(draft) if ready
          ready
        end
        ready
      rescue ex : NoQuorum
        # The others may be back soon.
        raise ex if urgent
        false
      end

      # Gives away everything that this node has, and removes it.
      private def leave(draft : Manifest) : Nil
        me = @id
        draft.nodes.delete(me)
        primaries = Hash(String, Int32).new(0)
        draft.slots.each { |slot| slot.primary.try { |id| primaries[id] += 1 } }
        draft.slots.each do |slot|
          slot.drop_replica(me)
          next unless slot.primary == me
          if heir = slot.in_sync.min_by? { |id| primaries[id] }
            slot.promote(heir, keep_old: false)
            primaries[heir] += 1
          else
            slot.reload(nil)
          end
        end
        Planner.place(draft)
      end

      # Writes that clients of this node are waiting for go to the new primaries.
      private def pass_on_writes : Nil
        @manifest = manifest = @control.manifest
        return if manifest.nodes.empty?
        @slots.each(&.resign)
        deadline = Cluster.clock + HAND_OVER_MS
        until @held.get == 0 || Cluster.clock > deadline
          sleep 1.millisecond
        end
      end

      # How long a node that stops waits for the others to take the writes it still holds.
      HAND_OVER_MS = 5000

      # --- As a replica ---

      private def upstream(id : String) : Upstream
        @adopting.synchronize { @upstreams[id] ||= Upstream.new(id) }
      end

      private def receive_append(request : Wire::Request) : Value
        opts = request.opts.not_nil!
        epoch = opts["epoch"].as(Int64)
        signal(@news) if epoch > @epoch
        from = upstream(opts["from"].as(String))

        replies = request.value.as(Array(Value)).map do |raw|
          id, term, prev_seq, prev_term, stored, writes, journal, since, committed = raw.as(Array(Value))
          entries = writes.as(Array(Value)).map_with_index { |item, i| Entry.from_value(prev_seq.as(Int64) + 1 + i, item) }
          slot = @slots[id.as(Int64).to_i32]
          status, seq, last_term = slot.append(from, term.as(Int64), prev_seq.as(Int64), prev_term.as(Int64), stored.as(Int64), entries, journal == true, since.as(Int64), committed.as(Int64), epoch)
          ([id, status, seq, last_term] of Value).as(Value)
        end

        # Whatever this confirms has to survive the end of the process.
        @disk.try(&.commit)

        # If the sender knows more than this node about who has which slot, it may have
        # given away some of those that this node still attributes to it.
        from.fresh_at = opts["echo"].as(Int64) if opts["complete"] == true && epoch <= @epoch
        Hash(String, Value){"at" => Cluster.clock, "epoch" => @epoch, "slots" => replies}
      end

      private def receive_manifest(request : Wire::Request) : Value
        if bytes = request.value
          @control.install(Manifest.decode(bytes.as(Bytes)))
          return @control.manifest.epoch
        end
        @control.manifest.encode
      end

      private def receive_load(request : Wire::Request) : Value
        opts = request.opts.not_nil!
        numbers = {"slot", "term", "transfer", "part", "parts", "seq", "last_term", "stored", "since"}.map { |key| opts[key].as(Int64) }
        id, term, transfer, part, parts, seq, last_term, stored, since = numbers
        slot = @slots[id.to_i32]
        return "stale" if term < slot.term

        complete = @incoming_mutex.synchronize do
          @incoming[slot.id] = {transfer, IO::Memory.new} if part == 0
          current, buffer = @incoming[slot.id]? || return "retry"
          return "retry" unless current == transfer
          buffer.write(request.value.as(Bytes))
          next if part < parts - 1
          @incoming.delete(slot.id)
          buffer
        end
        return "ok" unless complete

        reader = Wire::SliceReader.new(complete.to_slice)
        r = pointerof(reader)
        initial = r.value.read_byte
        unless (initial >> 5) == Wire::Codec::MAJOR_ARRAY && Wire::Codec.read_length_from(r, initial & 0x1f_u8) == 2
          raise Error.new("Invalid replica.load payload")
        end
        r.value.reserve(2)
        r.value.unreserve(1)
        state_bytes = Wire::Codec.skip_item_slice(r, Wire::Codec::MAX_DEPTH)
        r.value.unreserve(1)
        tail = Wire::Codec.read_value_from(r, Wire::Codec::MAX_DEPTH)
        Wire::Codec.reject_trailing_from!(reader)

        status = slot.install(upstream(opts["from"].as(String)), term, seq, last_term, stored, since, Slot::Tail.from_value(tail)) do
          slot.load_cbor(state_bytes) { |root| @engine.owner_roots(root) }
          @engine.rebuild_indexes(slot.shard, FastClock.now)
        end
        @disk.try(&.commit)
        status
      end
    end
  end
end

require "./routing"
require "./recovery"
require "./lost_writes"
