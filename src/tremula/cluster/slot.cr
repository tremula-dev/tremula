require "../commands/dispatcher"
require "./slot_log"
require "./disk_log"
require "./salvage"
require "./manifest"
require "./binary_path"
require "./lease"
require "./write_history"
require "./slot_objects"
require "./slot_gates"

module Tremula
  module Cluster
    # When a write counts as done, or which copies may answer a read.
    enum Consistency
      # Writes: the primary has it. Reads: from any copy that is up to date to within
      # `Settings#max_staleness`.
      Eventual
      # Writes only: all in-sync replicas have it. If there are none, a backup or the object
      # store has it.
      Replicated
      # Writes only: the object store has it, too.
      Durable
      # Reads only: from the primary.
      Primary
      # Reads only: from any copy. Nodes ask each other for this if a primary can't be
      # reached.
      Outdated

      def self.for_write(name : String) : Consistency
        case name
        when "eventual"   then Eventual
        when "replicated" then Replicated
        when "durable"    then Durable
        else                   raise ClientError.new("BADREQUEST", "The consistency of a write must be eventual, replicated, or durable")
        end
      end

      def self.for_read(name : String) : Consistency
        case name
        when "eventual" then Eventual
        when "primary"  then Primary
        when "outdated" then Outdated
        else                 raise ClientError.new("BADREQUEST", "The consistency of a read must be eventual or primary")
        end
      end
    end

    # When this node last knew that it had every write of the primary `id`.
    class Upstream
      getter id : String
      @fresh_at = Atomic(Int64).new(0_i64)

      def initialize(@id : String)
      end

      def fresh_at : Int64
        @fresh_at.get
      end

      def fresh_at=(time : Int64) : Nil
        @fresh_at.max(time)
      end
    end

    # This node's copy of a slot: the data, the log, and its role in keeping them the same
    # on all nodes. All state is guarded by the lock of the shard.
    class Slot
      enum Role
        # This node has no copy.
        None
        # This node is about to be the primary, but is still loading the data.
        Loading
        Primary
        Replica
      end

      # What became of a request. If it wasn't `accepted`, it had no effect, because this
      # node has the wrong role for it.
      record Outcome, accepted : Bool, response : Commands::Response = nil, seq : Int64 = 0_i64, term : Int64 = 0_i64, changed : Bool = false

      REFUSED = Outcome.new(accepted: false)

      private class Waiter
        getter seq : Int64
        getter? durable : Bool
        getter since : Int64 = Cluster.clock

        def initialize(@seq : Int64, @durable : Bool, &@done : Bool -> Nil)
        end

        def finish(confirmed : Bool) : Nil
          @done.call(confirmed)
        end
      end

      getter id : Int32
      getter shard : Shard
      getter log : SlotLog
      getter role = Role::None
      getter term = 0_i64
      # The last entry that this term took over from the previous ones.
      getter base = 0_i64
      # Whether the slot is just being handed to another node.
      getter? blocked = false
      # The object store has everything up to here.
      getter stored = 0_i64
      # What was stored up to here is part of the slot for good. After it, there may be writes
      # that this node has only stored because it had to stop (`Node#withdraw`).
      getter settled = 0_i64
      # The object store has a snapshot of this term, up to here.
      getter snapshot : Int64? = nil
      getter snapshot_at = 0_i64
      property snapshot_bytes = 1024
      # Whether the object store lacks entries that are no longer in the log.
      getter? snapshot_needed = false
      # Whether the object store knows about this term.
      getter? announced = false
      # Every required replica has everything up to here.
      getter committed = 0_i64
      # Up to where writes were confirmed before this node had its current role.
      @known_confirmed = 0_i64
      # Bytes logged since the last snapshot.
      getter logged = 0_i64
      # What a replica has to know at least to answer reads, see `written_elsewhere`.
      @forwarded_at = Atomic(Int64).new(0_i64)

      # Replicas
      @upstream : Upstream? = nil
      @synced = false
      # Whether there is only a log here so far, without the data that it starts from.
      @journal = false
      # Whether the primary of this term has sent this copy all that came before, too.
      @current = false
      # The latest manifest for which the primary has sent this copy everything that had been
      # confirmed by then, or -1.
      @confirmed_in = -1_i64
      # Since which manifest this node has had its copy.
      @since = 0_i64
      # Whether nobody has told this copy yet what is in the slot, not even that it is empty.
      @blank = true

      # Primaries. The replicas that have to have an entry before it is committed.
      @required = Set(String).new
      # The replicas and backups that can confirm writes.
      @confirming = Array(String).new
      # Up to where all of these have the writes. Unlike `committed`, this doesn't include what was
      # written while there were none.
      @replicated = 0_i64
      # With this, writes also have to be on the disk of this node. They are up to here.
      @disk : DiskLog? = nil
      @on_disk = 0_i64
      # The replicas that have the data, too, and not only the latest writes.
      @complete = Set(String).new
      # All replicas. Never changed in place, so that it can be read without the lock.
      @replicas = Set(String).new
      @acked = Hash(String, Int64).new
      # Since which manifest each of them has had its copy (`Assignment#held_since`).
      @held_since = Hash(String, Int64).new
      # What replicas that are being loaded will continue from.
      @held = Hash(String, Int64).new
      @backups = Array(String).new
      @waiters = Array(Waiter).new
      @history = WriteHistory.new

      def initialize(@shard : Shard, @dispatcher : Commands::Dispatcher, budget : LogBudget, @lease : -> Bool)
        @id = @shard.id
        @log = SlotLog.new(budget)
      end

      def synchronize(&)
        @shard.synchronize { yield }
      end

      def read_sync(&)
        @shard.read_sync { yield }
      end

      # --- Requests ---

      # Whether this node may answer a read of the slot. `since` is when a replica must have
      # been up to date at least.
      def readable?(consistency : Consistency, since : Int64) : Bool
        return copy? if consistency.outdated?
        case @role
        when .primary? then !consistency.primary? || (!@blocked && @lease.call)
        when .replica? then !consistency.primary? && replica_fresh?(since)
        else                false
        end
      end

      private def replica_fresh?(since : Int64) : Bool
        upstream = @upstream || return false
        @synced && upstream.fresh_at >= Math.max(since, @forwarded_at.get)
      end

      # Called after another node has carried out a write that came from this one. Whoever
      # sent it must not get older data from the copy here.
      def written_elsewhere : Nil
        # Something from the same millisecond may be older.
        @forwarded_at.max(Cluster.clock + 1)
      end

      # Whether there is a complete copy, though it may be outdated.
      def copy? : Bool
        @role.primary? || (@role.replica? && !@journal && @log.last_seq > 0)
      end

      def read(request : Wire::Request, now : Time, consistency : Consistency, since : Int64) : Outcome
        synchronize do
          return REFUSED unless readable?(consistency, since)
          authorize_read(request, now)
          Outcome.new(true, @dispatcher.execute(request, now: now))
        rescue ex : ClientError
          Outcome.new(true, ex)
        end
      end

      def writable? : Bool
        @role.primary? && !@blocked && @lease.call
      end

      # Whether the write has been applied.
      def written?(id : WriteId?) : Bool
        return false unless id
        synchronize { !@history.find(id).nil? }
      end

      # Applies a write and records it for the replicas, unless that has happened before.
      def write(request : Wire::Request, now : Time, id : WriteId? = nil, announce : Bool = true) : Outcome
        synchronize do
          return REFUSED unless writable?
          if id && (result = @history.find(id))
            return Outcome.new(true, result.response, result.seq, @term)
          end
          before = @log.last_seq
          response = begin
            expire_before(request, now)
            request.op == "call" ? call(request, now, id, announce) : apply(request, now, id, announce)
          rescue ex : ClientError
            ex
          end
          Outcome.new(true, response, @log.last_seq, @term, @log.last_seq > before)
        end
      end

      private def apply(request : Wire::Request, now : Time, id : WriteId?, announce : Bool = true) : Commands::Response
        return apply_gated(request, now, id, announce) if gated?(request)
        version = @shard.version
        response = @shard.record(now) { |time| @dispatcher.execute(request, replaying: !announce, now: time) }
        if @shard.dirty?
          # What has failed can be tried again as if it were new.
          id = nil if response.is_a?(ClientError)
          log_write(request, version, id)
          @history.add(id, @log.last_seq, response.as(Value), @shard.clock) if id
        end
        response
      end

      # Applies a simple dotted write on the local primary without allocating `Wire::Request`
      # or re-encoding the CBOR request payload into the replication log.
      def write_dotted(
        dp : DottedPath | Pathological::EncodedPath,
        depth : Int32,
        raw : Wire::RawRequest,
        raw_payload : Bytes,
        now : Time,
      ) : Outcome
        synchronize do
          # What has expired may be something for a class.
          return REFUSED if !writable? || expiry_first?(now) || gated?(dp)
          version = @shard.version
          response : Commands::Response = @shard.record(now) do |time|
            case raw.op
            when "incr"
              delta = raw.value.as?(Int64) || 1_i64
              @shard.incr_by_dotted(dp, depth, delta, time)
            when "set"
              if rv = raw.raw_value_bytes
                @shard.set_dotted_raw(dp, depth, rv, raw.raw_value_is_string?, time)
              elsif cbor = raw.raw_cbor_value
                @shard.set_dotted_cbor(dp, depth, cbor, time)
              else
                @shard.set_dotted(dp, depth, raw.value, time)
              end
            when "del"
              @shard.delete_dotted(dp, time)
            when "stream.add"
              entry = @shard.stream_add_dotted(dp, depth, raw.value, max_len: raw.stream_max_len, max_age_ms: raw.stream_max_age_ms, now: time)
              entry.id.to_s
            else
              return REFUSED
            end
          end
          if @shard.dirty?
            log_write_payload(raw_payload.dup, version, nil)
          end
          Outcome.new(true, response, @log.last_seq, @term, @shard.dirty?)
        end
      end

      # `version` is that of the slot before the write.
      private def log_write(request : Wire::Request, version : UInt64, id : WriteId? = nil) : Nil
        payload = request.raw_payload.try(&.dup) || Wire::Codec.encode_request(request)
        log_write_payload(payload, version, id)
      end

      private def log_write_payload(payload : Bytes, version : UInt64, id : WriteId? = nil) : Nil
        @lineage.note(@term, @log.last_seq + 1, version)
        entry = @log.append(@term, @shard.clock, payload, id)
        @logged += entry.bytes
        advance_commit if @required.empty?
      end

      # Frees expired nodes and yields their paths.
      def sweep(now : Time, max : Int32, & : String ->) : Bool
        synchronize do
          return false unless writable?
          guard_objects
          changed = expire_objects(now, max)
          version = @shard.version
          hidden = @shard.hidden_items
          freed = @shard.record(now) do |time|
            @shard.sweep(time, max) do |segments|
              forget_accepted(segments)
              yield Paths.join(segments)
            end
          end
          @accepted.clear if @shard.hidden_items != hidden
          return changed if freed == 0
          # Without this, replicas wouldn't know that time has passed.
          log_write(Wire::Request.new("sweep"), version)
          true
        end
      end

      # Calls the block with true once a write is confirmed, or with false if this node
      # stops being the primary before that. The block is called with the slot locked and
      # must not wait.
      def when_confirmed(seq : Int64, term : Int64, durable : Bool, &done : Bool -> Nil) : Nil
        synchronize { watch(Waiter.new(seq, durable, &done), term) }
      end

      private def watch(waiter : Waiter, term : Int64) : Nil
        if !(@role.primary? && @term == term)
          waiter.finish(false)
        elsif confirmed?(waiter.seq, waiter.durable?)
          waiter.finish(true)
        else
          @waiters << waiter
        end
      end

      # Waits until a write is confirmed. Returns false if that isn't going to happen, or
      # not within `timeout`.
      def wait(seq : Int64, term : Int64, durable : Bool, timeout : Time::Span) : Bool
        done = Channel(Bool).new(1)
        waiter = Waiter.new(seq, durable) { |confirmed| done.send(confirmed) }
        synchronize { watch(waiter, term) }
        select
        when result = done.receive
          result
        when timeout(timeout)
          synchronize { @waiters.reject!(&.same?(waiter)) }
          false
        end
      end

      # Whether only the object store can confirm a write at the moment.
      def alone? : Bool
        @confirming.empty?
      end

      # A write that the object store has is safe even without a replica, unless another node
      # may have taken over without it.
      private def confirmed?(seq : Int64, durable : Bool) : Bool
        return true if @settled >= seq
        @committed >= seq && (@stored >= seq || (!durable && @replicated >= seq && on_disk >= seq))
      end

      # Up to where the disk doesn't hold up confirmations.
      private def on_disk : Int64
        @disk.try(&.healthy?) ? @on_disk : Int64::MAX
      end

      # Up to where the writes are known to be confirmed. There may be some more.
      def confirmed : Int64
        now = @role.primary? ? Math.min(Math.max(@stored, Math.min(@replicated, on_disk)), @committed) : 0_i64
        Math.max(Math.max(@known_confirmed, @settled), now)
      end

      # Keeps the writes of this copy on the disk as well.
      def record_in(disk : DiskLog) : Nil
        @disk = disk if disk.sync?
        @log.on_change = ->(entry : Entry?) do
          if entry
            disk.add(@id, entry) { @lineage.base(entry.term) }
          else
            @on_disk = 0_i64
            disk.reset(@id)
          end
        end
      end

      # Called when the disk has the writes of this copy up to `seq`. `copy` tells which one that is
      # about (`DiskLog#copy`).
      def on_disk!(copy : Int64, seq : Int64) : Nil
        synchronize do
          next unless @disk.try(&.copy(@id)) == copy
          @on_disk = Math.max(@on_disk, seq)
          notify_waiters
        end
      end

      # Called when the disk has failed, so that nothing waits for it any more.
      def disk_failed : Nil
        synchronize { notify_waiters }
      end

      # Notes in the journal how much of it is still needed.
      def mark(disk : DiskLog) : Nil
        synchronize { disk.mark(@id, @settled, confirmed) if @role.primary? || @role.replica? }
      end

      # Adds everything to the journal again that isn't in the object store.
      def record_again(disk : DiskLog) : Nil
        synchronize do
          disk.reset(@id)
          @log.after(Math.max(@settled, @log.start_seq)).try &.each { |entry| disk.add(@id, entry) { @lineage.base(entry.term) } }
        end
      end

      private def notify_waiters : Nil
        return if @waiters.empty?
        @waiters.reject! do |waiter|
          confirmed = confirmed?(waiter.seq, waiter.durable?)
          waiter.finish(true) if confirmed
          confirmed
        end
      end

      # Lets writes fail that have waited since before `deadline`, and, with `stored`, also those that
      # only the object store can confirm.
      def give_up(deadline : Int64, stored : Bool) : Nil
        return if @waiters.empty?
        synchronize do
          given_up, @waiters = @waiters.partition { |waiter| waiter.since < deadline || (stored && (waiter.durable? || alone?)) }
          given_up.each(&.finish(false))
        end
      end

      # The node is about to stop, so its writes have to be confirmed by the next primary.
      def resign : Nil
        synchronize { fail_waiters }
      end

      private def fail_waiters : Nil
        waiters = @waiters
        @waiters = Array(Waiter).new
        waiters.each(&.finish(false))
      end

      # --- Changing roles ---

      # Prepares for loading the slot from the object store as the primary of `term`. The
      # log of the copy here is kept, because it can have writes that aren't stored yet.
      def start_loading(term : Int64) : Nil
        synchronize do
          kept = Kept.new(@log.start_seq, @log.start_term, @log.after(@log.start_seq) || Array(Entry).new) if @role.replica?
          kept ||= @kept if @role.loading?
          clear
          @kept = kept
          @role = Role::Loading
          @term = term
        end
      end

      # Replaces the data, which this node becomes the primary of. Returns false if it was
      # assigned to another one in the meantime. The block returns up to where the object store
      # has it for certain.
      def finish_loading(term : Int64, & : -> Int64) : Bool
        synchronize do
          return false unless @role.loading? && @term == term
          @stored = yield
          repeat_kept
          lead(term)
          true
        end
      end

      # The log of a copy that is being replaced with what the object store has.
      private record Kept, start_seq : Int64, start_term : Int64, entries : Array(Entry) do
        def term_at(seq : Int64) : Int64?
          return @start_term if seq == @start_seq
          @entries[seq - @start_seq - 1].term if @start_seq < seq <= @start_seq + @entries.size
        end
      end
      @kept : Kept? = nil

      # Applies the writes that the object store doesn't have, but this copy had. That they
      # continue what was loaded is certain if both have the same last entry.
      private def repeat_kept : Nil
        kept = @kept || return
        @kept = nil
        return unless kept.term_at(@log.last_seq) == @log.last_term
        kept.entries[(@log.last_seq - kept.start_seq).to_i..].each { |entry| repeat(entry) }
      end

      # Turns the replica into the primary. Returns false if there is nothing to go on.
      def take_over(term : Int64) : Bool
        synchronize do
          return false unless @role.replica? && !@journal && !@blank
          lead(term)
          true
        end
      end

      private def lead(term : Int64) : Nil
        @role = Role::Primary
        @blank = false
        @term = term
        @base = @log.last_seq
        @settled = @stored
        @salvaged.clear
        @broken.clear
        @accepted.clear
        @snapshot = nil
        @snapshot_at = Cluster.clock
        @announced = false
        @blocked = false
        @upstream = nil
        @synced = false
        @required.clear
        @acked.clear
        @held_since = Hash(String, Int64).new
        @held.clear
        @complete.clear
        @confirming = Array(String).new
        @replicated = 0_i64
        # Older entries are only as good as committed once the replicas confirm them.
        @committed = 0_i64
        @snapshot_needed = @stored < @log.start_seq
      end

      # Sets which replicas a primary has. `backups` are the learners that confirm writes
      # because there is no in-sync replica. What a replica had doesn't count any more if it has
      # had to start over, according to `held_since`.
      def replicas(in_sync : Array(String), learners : Array(String), backups : Array(String) = Array(String).new, held_since : Hash(String, Int64) = Hash(String, Int64).new) : Nil
        synchronize do
          return unless @role.primary?
          held_since.each do |id, epoch|
            next if @held_since[id]? == epoch
            @required.delete(id)
            @complete.delete(id)
            @acked.delete(id)
          end
          @held_since = held_since
          # Together, a backup and the object store have to have everything.
          backups = Array(String).new if !in_sync.empty? || @log.start_seq > @stored
          joining = @required.select { |id| learners.includes?(id) }
          @required = in_sync.to_set.concat(backups).concat(joining)
          @confirming = in_sync + backups
          @backups = backups
          @complete.select! { |id| in_sync.includes?(id) || learners.includes?(id) }
          @replicas = in_sync.to_set.concat(learners)
          @acked.select! { |id, _| in_sync.includes?(id) || learners.includes?(id) }
          @held.select! { |id, _| in_sync.includes?(id) || learners.includes?(id) }
          advance_commit
          notify_waiters
        end
      end

      # Becomes a replica in `term`, or stays one. Keeps the data, which it has had `since` some
      # manifest.
      def follow(term : Int64, since : Int64 = 0_i64) : Nil
        synchronize do
          @since = since
          return if @role.replica? && @term >= term
          fail_waiters
          @known_confirmed = confirmed
          @journal = false unless @role.replica?
          # Whoever comes next may not have what only this node has stored.
          @stored = @settled
          @role = Role::Replica
          @term = Math.max(@term, term)
          @kept = nil
          @current = false
          @confirmed_in = -1_i64
          @blocked = false
          @synced = false
          @upstream = nil
        end
      end

      # Drops the copy.
      def leave : Nil
        synchronize do
          return if @role.none?
          clear
          @role = Role::None
        end
      end

      private def clear : Nil
        fail_waiters
        set_aside
        @shard.reset!
        forget_objects
        @history.clear
        @lineage.clear
        @salvaged.clear
        @log.reset(0_i64, 0_i64)
        @term = @base = @stored = @settled = @committed = @logged = @known_confirmed = 0_i64
        @snapshot = nil
        @snapshot_needed = @announced = @blocked = @synced = @journal = @current = false
        @confirmed_in = -1_i64
        @blank = true
        @kept = nil
        @upstream = nil
        @required.clear
        @acked.clear
        @held_since = Hash(String, Int64).new
        @held.clear
        @complete.clear
        @backups = Array(String).new
        @confirming = Array(String).new
        @replicated = 0_i64
      end

      # Stops all writes, and returns the last one that has been made.
      def block : Int64?
        synchronize do
          return unless @role.primary?
          @blocked = true
          @log.last_seq
        end
      end

      def unblock : Nil
        synchronize { @blocked = false }
      end

      # --- As a primary ---

      def replica_of_mine?(node : String) : Bool
        @role.primary? && @replicas.includes?(node)
      end

      # Whether the node keeps the latest writes for the case that this one fails.
      def backup?(node : String) : Bool
        @backups.includes?(node)
      end

      # Notes that a replica has the writes up to `seq` and, if it is `complete`, the data
      # that they started from. It may have dropped them if it has a new copy `since` then.
      def acknowledge(replica : String, term : Int64, seq : Int64, complete : Bool = true, since : Int64 = 0_i64) : Nil
        synchronize do
          return unless @role.primary? && @term == term && since == held_since(replica)
          @complete << replica if complete
          @acked[replica] = Math.max(seq, @acked[replica]? || 0_i64)
          advance_commit
        end
      end

      # Since when a replica has had its copy.
      def held_since(replica : String) : Int64
        @held_since[replica]? || 0_i64
      end

      def acked(replica : String) : Int64?
        synchronize { @acked[replica]? }
      end

      private def advance_commit : Nil
        seq = @required.empty? ? @log.last_seq : @required.min_of { |id| @acked[id]? || 0_i64 }
        replicated = @confirming.min_of? { |id| @acked[id]? || 0_i64 } || 0_i64
        progress = seq > @committed || replicated > @replicated
        @committed = Math.max(@committed, seq)
        @replicated = replicated
        notify_waiters if progress
      end

      # Makes writes wait for a learner that has nearly caught up. Returns whether it has
      # everything that is committed, so that it can be declared in-sync. `since` tells which copy
      # that is about.
      def join(replica : String, since : Int64 = 0_i64) : Bool
        synchronize do
          return false unless @role.primary? && since == held_since(replica)
          acked = @acked[replica]? || return false
          return false unless @complete.includes?(replica)
          unless @required.includes?(replica)
            return false if @log.last_seq - acked > JOIN_DISTANCE
            @required << replica
          end
          acked >= @committed && @committed >= @base
        end
      end

      # Whether writes wait for `replica`, and it only lacks the latest ones.
      def joining?(replica : String) : Bool
        synchronize { @required.includes?(replica) && @complete.includes?(replica) }
      end

      JOIN_DISTANCE = 10_000

      # Gives up on a learner that was about to join. It must be certain that no manifest
      # declares it in-sync.
      def unjoin(replica : String) : Nil
        synchronize do
          next unless @required.delete(replica)
          # Without a backup, only the object store confirms writes.
          if @backups.includes?(replica)
            @backups = @backups.reject(replica)
            @confirming = @confirming.reject(replica)
          end
          advance_commit
        end
      end

      # Keeps the entries after `seq` for a replica that will need them, until `release`.
      def hold(replica : String, seq : Int64) : Nil
        synchronize { @held[replica] = seq }
      end

      def release(replica : String) : Nil
        synchronize { @held.delete(replica) }
      end

      # Whether some writes can only be confirmed by the object store.
      def awaits_store? : Bool
        return false if @waiters.empty?
        synchronize { @role.primary? && (alone? ? !@waiters.empty? : @waiters.any?(&.durable?)) }
      end

      # Whether this primary has writes that aren't in the object store.
      def unsaved? : Bool
        @role.primary? && @log.last_seq > @stored
      end

      # --- As a replica ---

      # Whether this copy and the object store together have everything that the primary of
      # `term` has confirmed: since the manifest `backed_since`, it doesn't confirm anything
      # without this one, and it has sent this one everything from before that.
      def vouches?(term : Int64, backed_since : Int64 = 0_i64) : Bool
        synchronize { @role.replica? && @term == term && @confirmed_in >= backed_since }
      end

      # Repeats entries of the primary. Returns how that went, and what this copy ends with:
      #
      # - ok: it has everything that was sent, or had it already
      # - journal: the same, but it doesn't have the data that the log starts from
      # - mismatch: it ends with something else than what comes before the entries
      # - stale: the sender isn't the primary any more
      # - retry: the node doesn't know yet that it should be a replica
      #
      # With `journal`, this copy is of no use. It is replaced with a log that starts with the
      # entries, until the data arrives. `committed` is what the primary had confirmed at most when
      # it sent this, and `epoch` the manifest that it knew.
      def append(from : Upstream, term : Int64, prev_seq : Int64, prev_term : Int64, stored : Int64, entries : Array(Entry), journal : Bool = false, since : Int64 = 0_i64, committed : Int64 = 0_i64, epoch : Int64 = 0_i64) : {String, Int64, Int64}
        synchronize do
          status = accept(from, term, since)
          if status.nil?
            start_journal(prev_seq, prev_term) if journal
            status = append_entries(term, prev_seq, prev_term, stored, entries)
            @confirmed_in = Math.max(@confirmed_in, epoch) if @current && @log.last_seq >= committed
            @known_confirmed = Math.max(@known_confirmed, Math.min(committed, @log.last_seq)) if @current
          end
          {status, @log.last_seq, @log.last_term}
        end
      end

      # Checks whether to listen to the primary of `term`. Returns why not.
      private def accept(from : Upstream, term : Int64, since : Int64) : String?
        return "stale" if term < @term
        # Whoever confirms writes of a term has to know the manifest it is from. If the primary
        # means another copy than this one, one of the two doesn't know yet that it was dropped.
        return "retry" unless @role.replica? && term == @term && since == @since
        @upstream = from
        nil
      end

      private def append_entries(term : Int64, prev_seq : Int64, prev_term : Int64, stored : Int64, entries : Array(Entry)) : String
        fresh = entries
        if @log.last_seq != prev_seq || @log.last_term != prev_term
          known = entries.count { |entry| entry.seq <= @log.last_seq }
          overlap = known == 0 ? @log.term_at(prev_seq) == prev_term : @log.term_at(entries[known - 1].seq) == entries[known - 1].term
          last = prev_seq + entries.size
          # Entries that the primary doesn't have can only be from an earlier term.
          extra = @log.last_seq > last && @log.last_term != term
          if !overlap || extra
            @synced = @current = false
            @confirmed_in = -1_i64
            return "mismatch"
          end
          fresh = entries[known..]
        end
        fresh.each { |entry| @journal ? @log.push(entry) : repeat(entry) }
        @stored = @settled = Math.max(@settled, Math.min(stored, @log.last_seq))
        @synced = !@journal
        @current = true
        @blank = false
        @journal ? "journal" : "ok"
      end

      # Replaces an outdated copy with a log that starts after `seq`.
      private def start_journal(seq : Int64, term : Int64) : Nil
        set_aside
        @shard.reset!
        forget_objects
        @history.clear
        @lineage.clear
        @log.reset(seq, term)
        @stored = @settled = seq
        @synced = false
        @journal = true
      end

      # Applies a recorded write again.
      def repeat(entry : Entry) : Nil
        @lineage.note(entry.term, entry.seq, @shard.version)
        response = begin
          repeat_fast(entry)
        rescue ex : ClientError
          # It has failed on the primary, too, but restarted an idle expiry before that.
          ex
        end
        if response.nil?
          request = BinaryPath.decode(entry.payload)
          response = @shard.record(entry.time) do |time|
            next load_guard(request.value) if request.op == Objects::GUARD
            @dispatcher.execute(request, replaying: true, now: time)
          end
        end
        check_known(entry, response) if response.is_a?(ClientError)
        @log.push(entry)
        if (id = entry.id) && !response.is_a?(ClientError)
          @history.add(id, entry.seq, response, @shard.clock)
        end
      end

      private def repeat_fast(entry : Entry) : Commands::Response?
        return unless @dispatcher.engine.indexes.empty?
        raw = Wire::Codec.decode_raw_request(entry.payload)
        return if raw.opts
        op = raw.op
        return unless op == "incr" || op == "set" || op == "del" || op == "stream.add"
        return if raw.has_stream_opts? && op != "stream.add"

        if op == "del"
          return if raw.has_value?
        elsif op == "incr"
          return unless raw.raw_value_bytes.nil? && raw.raw_cbor_value.nil? && (raw.value.nil? || raw.value.is_a?(Int64))
        elsif op == "stream.add"
          return if raw.value.nil?
        else # set
          return unless raw.raw_value_bytes || raw.raw_cbor_value || raw.value.is_a?(Int64 | Float64 | Bool | Time)
        end

        path = raw.path_bytes || return
        dp = case raw.path_kind
             when .text?   then DottedPath.try_parse(path)
             when .binary? then Pathological::EncodedPath.try_parse(path)
             end
        return unless dp
        _, depth = @dispatcher.engine.router.route_dotted(dp) || return

        @shard.record(entry.time) do |time|
          case op
          when "incr"
            delta = raw.value.as?(Int64) || 1_i64
            @shard.incr_by_dotted(dp, depth, delta, time).as(Commands::Response)
          when "set"
            if rv = raw.raw_value_bytes
              @shard.set_dotted_raw(dp, depth, rv, raw.raw_value_is_string?, time).as(Commands::Response)
            elsif cbor = raw.raw_cbor_value
              @shard.set_dotted_cbor(dp, depth, cbor, time).as(Commands::Response)
            else
              @shard.set_dotted(dp, depth, raw.value, time).as(Commands::Response)
            end
          when "del"
            @shard.delete_dotted(dp, time).as(Commands::Response)
          else # stream.add
            @shard.stream_add_dotted(dp, depth, raw.value, max_len: raw.stream_max_len, max_age_ms: raw.stream_max_age_ms, now: time).id.to_s.as(Commands::Response)
          end
        end
      end

      # The part of a log that the object store may lack. The first of its entries, if any, comes
      # after `start_seq`.
      record Tail, start_seq : Int64, start_term : Int64, entries : Array(Entry) do
        def to_value : Value
          [@start_seq, @start_term, @entries.map(&.to_value.as(Value))] of Value
        end

        def self.from_value(value : Value) : Tail
          start_seq, start_term, entries = value.as(Array(Value))
          first = start_seq.as(Int64) + 1
          new(start_seq.as(Int64), start_term.as(Int64), entries.as(Array(Value)).map_with_index { |entry, i| Entry.from_value(first + i, entry) })
        end
      end

      # A copy needs this in addition to the data. Otherwise, it couldn't give the latest writes
      # to a primary that lacks them.
      def tail : Tail
        synchronize do
          start = Math.max(@log.start_seq, Math.min(@settled, @log.last_seq))
          Tail.new(start, @log.term_at(start).not_nil!, @log.after(start).not_nil!)
        end
      end

      # Replaces everything with a state of the primary, but keeps what a journal has after it.
      # `tail` ends with the last write that is part of the state.
      def install(from : Upstream, term : Int64, seq : Int64, last_term : Int64, stored : Int64, since : Int64 = 0_i64, tail : Tail? = nil, & : ->) : String
        synchronize do
          if refusal = accept(from, term, since)
            return refusal
          end
          if @current
            # There can be several complete copies on the way. An older one has nothing new, and
            # this node may have confirmed what it lacks.
            return "ok" if !@journal && seq <= @log.last_seq
            return "retry" if @journal && seq < @log.start_seq
          end
          later = @log.after(seq) if @journal && @log.term_at(seq) == last_term
          set_aside
          @journal = false
          yield
          if tail
            @log.reset(tail.start_seq, tail.start_term)
            tail.entries.each { |entry| @log.push(entry) }
          else
            @log.reset(seq, last_term)
          end
          later.try(&.each { |entry| repeat(entry) })
          @stored = @settled = stored
          @synced = @current = true
          @blank = false
          "ok"
        end
      end

      # The complete state, with the sequence number and term it ends with.
      def dump : {Value, Int64, Int64}
        synchronize do
          state = [@shard.dump, @history.to_value, @lineage.to_value] of Value
          state << @guard.to_value unless @guard.patterns.empty?
          {state, @log.last_seq, @log.last_term}
        end
      end

      # Streams the exact same CBOR payload as `Wire::Codec.encode_value(dump[0], io)`
      # directly to `io` without building an intermediate `Value` tree.
      def dump_cbor(io : IO) : {Int64, Int64}
        synchronize do
          guarded = !@guard.patterns.empty?
          Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, guarded ? 4_u64 : 3_u64)
          @shard.dump_cbor(io)
          Wire::Codec.encode_value(@history.to_value, io)
          Wire::Codec.encode_value(@lineage.to_value, io)
          Wire::Codec.encode_value(@guard.to_value, io) if guarded
          {@log.last_seq, @log.last_term}
        end
      end

      # Replaces the data with the result of `dump`. See `Shard#load`.
      def load(state : Value, & : Tremula::Node -> Array(String)) : Nil
        data, history, lineage = parts = state.as(Array(Value))
        check_parts(parts.size)
        @shard.load(data) { |root| yield root }
        @history.load(history)
        @lineage.load(lineage)
        load_guard(parts[3]? || Array(Value).new)
      end

      # A write that has failed on the primary fails here as well, even if that was because of an unknown
      # operation in a batch. But only a newer version could have written something that is unknown as a whole.
      private def check_known(entry : Entry, error : ClientError) : Nil
        return unless error.code == "UNKNOWNOP"
        op = BinaryPath.decode(entry.payload).op
        return if op.in?(Objects::APPLY, Objects::GUARD) || Commands::Schema::OPS.has_key?(op)
        raise Storage::FormatError.new("Write #{entry.seq} of slot #{@id} is #{op}, which this version doesn't know. Use a newer version of Tremula")
      end

      private def check_parts(size : Int32) : Nil
        Storage::Format.limit!("The state of slot #{@id}", size, 4)
      end

      # Streams a CBOR slot snapshot directly into `@shard` without building an
      # intermediate `Value` mirror.
      def load_cbor(bytes : Bytes, & : Tremula::Node -> Array(String)) : Nil
        reader = Wire::SliceReader.new(bytes)
        r = pointerof(reader)
        load_cbor(r) { |root| yield root }
        Wire::Codec.reject_trailing_from!(reader)
      end

      def load_cbor(r : Pointer(Wire::SliceReader), & : Tremula::Node -> Array(String)) : Nil
        initial = r.value.read_byte
        size = Wire::Codec.read_length_from(r, initial & 0x1f_u8) if (initial >> 5) == Wire::Codec::MAJOR_ARRAY
        raise Error.new("Invalid slot snapshot") unless size && size >= 3
        check_parts(size)
        r.value.reserve(size)
        r.value.unreserve(1)
        @shard.load_cbor(r) { |root| yield root }
        r.value.unreserve(1)
        @history.load(Wire::Codec.read_value_from(r, Wire::Codec::MAX_DEPTH))
        r.value.unreserve(1)
        @lineage.load(Wire::Codec.read_value_from(r, Wire::Codec::MAX_DEPTH))
        return load_guard(Array(Value).new) if size == 3
        r.value.unreserve(1)
        load_guard(Wire::Codec.read_value_from(r, Wire::Codec::MAX_DEPTH))
      end

      # --- The object store ---

      # Called when entries up to `seq` are in the object store. They are `settled` if all
      # replicas have them, too.
      def stored!(term : Int64, seq : Int64, settled : Bool = true) : Nil
        synchronize do
          return unless @role.primary? && @term == term
          @announced = true
          @stored = Math.max(@stored, seq)
          @settled = Math.max(@settled, seq) if settled
          notify_waiters
        end
      end

      # Called when a snapshot of the state at `seq` is in the object store.
      def snapshot!(term : Int64, seq : Int64) : Nil
        synchronize do
          return unless @role.primary? && @term == term
          @snapshot = seq
          @snapshot_at = Cluster.clock
          @logged = @log.after(seq).try(&.sum(0_i64, &.bytes)) || 0_i64
          stored!(term, seq)
          @snapshot_needed = @stored < @log.start_seq
        end
      end

      # Forgets entries that are in the object store, except for the last `keep` bytes. With
      # `force`, also those that a replica still needs, which then has to load the slot again.
      def trim(keep : Int64, force : Bool = false) : Nil
        synchronize do
          return if @role.none? || @role.loading?
          safe = @settled
          # A former primary doesn't have to care about its replicas of then.
          if @role.primary? && !force
            @acked.each_value { |seq| safe = Math.min(safe, seq) }
            @held.each_value { |seq| safe = Math.min(safe, seq) }
          end
          @log.trim(safe, keep)
        end
      end
    end
  end
end
