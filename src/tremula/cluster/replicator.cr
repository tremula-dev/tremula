require "sync"
require "tremula/client"
require "./slot"
require "tremula/cluster/peer_pool"
require "./settings"
require "./background"

module Tremula
  module Cluster
    # Sends the writes of all slots that this node is the primary of to one other node that
    # has replicas of them. There is only ever one message on its way, which has everything
    # that came up while the previous one was, so the replicas stay as close as the network
    # allows without a message for each write.
    class Replicator
      enum Phase
        # It isn't known what the replica has.
        Probe
        # The replica has everything up to `sent`.
        Stream
        # The replica needs, or is just being sent, the complete slot.
        Load
        # The same, but it gets new writes in the meantime.
        Journal
      end

      private class Progress
        getter term : Int64
        # Which copy this is about (`Assignment#held_since`).
        getter since : Int64
        property phase = Phase::Probe
        property sent = 0_i64
        property sent_stored = -1_i64
        # The manifest that was in effect at the time.
        property sent_epoch = -1_i64
        # Whether the next message starts a journal.
        property? starting = false
        # Whether the replica has been sent the complete slot.
        property? installed = false

        def initialize(@term : Int64, @since : Int64)
        end
      end

      MAX_MESSAGE_BYTES = 256_i64 * 1024
      LOAD_PART_BYTES   = 1024 * 1024
      # Writes wait for backups. One that lacks more entries than this gets what isn't in the
      # object store yet first, and the rest later.
      MAX_CATCH_UP = 32
      LOAD_TIMEOUT = 15.seconds

      getter peer : NodeInfo
      # When the replica node last replied.
      @replied_at = Atomic(Int64).new(Cluster.clock)
      @progress = Hash(Int32, Progress).new
      @mutex = Sync::Mutex.new
      @wake = Channel(Nil).new(1)
      @awake = Atomic(Bool).new(false)
      @loads : Channel(Int32)
      @queued_loads = Set(Int32).new
      # A time on the clock of the replica, from its latest reply.
      @echo = 0_i64
      @closed = Atomic(Bool).new(false)
      # How often in a row the node wasn't ready for something.
      @refusals = 0

      # What a replicator needs to know about the node it belongs to.
      module Host
        # The epoch of the manifest in effect, and whether this node certainly is the primary
        # of its slots.
        abstract def standing : {Int64, Bool}
        # The manifest in effect, for a node that doesn't have it yet.
        abstract def current_manifest : Wire::Request
        # Called if another node knows a newer manifest.
        abstract def outdated : Nil
        # Called if a replica has just caught up.
        abstract def caught_up : Nil
        # Whether a node that may have the slot already could still come back.
        abstract def spare?(slot : Slot, node : String) : Bool
      end

      def initialize(@self_id : String, @peer : NodeInfo, @slots : Array(Slot), @peers : PeerPool, @settings : Settings, @host : Host)
        @loads = Channel(Int32).new(@slots.size)
        Background.start { run }
        Background.start { run_loads }
      end

      # Sends what is new now, without waiting for the next heartbeat.
      @[AlwaysInline]
      def wake : Nil
        return if @awake.get(:relaxed) || @awake.swap(true)
        select
        when @wake.send(nil)
        else
        end
      rescue Channel::ClosedError
      end

      # How long the node hasn't replied for.
      def silence : Time::Span
        (Cluster.clock - @replied_at.get).milliseconds
      end

      def close : Nil
        return if @closed.swap(true)
        @wake.close
        @loads.close
      end

      private def run : Nil
        connection : Client? = nil
        failures = 0
        until @closed.get
          select
          when @wake.receive?
          when timeout(@settings.heartbeat)
          end
          break if @closed.get
          @awake.set(false)

          begin
            if connection.nil? || connection.closed?
              connection = @peers.connect(@peer)
            end
            # Whatever comes up during the exchange is sent right after it.
            while exchange(connection)
            end
            failures = 0
          rescue ex : IO::Error | ClientError
            Log.debug { "Replicating to #{@peer.id}: #{ex.message}" }
            connection.try(&.close)
            @mutex.synchronize { @progress.each_value { |progress| progress.phase = Phase::Probe unless progress.phase.load? } }
            failures += 1
            sleep Math.min(500, 20 << Math.min(failures, 5)).milliseconds
          end
        end
      ensure
        connection.try(&.close)
      end

      # Sends one message and handles the reply. Returns whether there is more to send.
      private def exchange(connection : Client) : Bool
        epoch, certain = @host.standing
        sections, complete, more = assemble(epoch)
        opts = Hash(String, Value){"from" => @self_id, "epoch" => epoch, "echo" => @echo, "complete" => complete && certain}
        reply = connection.call(
          Wire::Request.new("replica.append", value: sections, opts: opts),
          forwarded: true, timeout: @settings.replica_timeout
        ).as(Hash(String, Value))

        @replied_at.set(Cluster.clock)
        @echo = reply["at"].as(Int64)
        known = reply["epoch"].as(Int64)
        @host.outdated if known > epoch
        if known < epoch
          # It can't confirm anything before it knows this.
          connection.call(@host.current_manifest, forwarded: true, timeout: @settings.replica_timeout)
          more = true
        end
        refused = false
        reply["slots"].as(Array(Value)).each do |raw|
          id, status, seq, term = raw.as(Array(Value))
          refused ||= status == "retry"
          retry = handle(@slots[id.as(Int64).to_i32], status.as(String), seq.as(Int64), term.as(Int64))
          more ||= retry
        end
        return more unless refused || @refusals > 0
        @refusals = refused ? @refusals + 1 : 0
        # It is probably just adopting the manifest. If not, the next heartbeat is soon enough.
        return more unless refused && @refusals < MAX_REFUSALS
        sleep 1.millisecond
        true
      end

      MAX_REFUSALS = 50

      # The new entries of all slots. Also returns whether that is all there is to know for
      # every replica that takes itself for up to date, and whether something was left out
      # that can be sent next.
      private def assemble(epoch : Int64) : {Array(Value), Bool, Bool}
        sections = Array(Value).new
        complete = true
        more = false
        budget = MAX_MESSAGE_BYTES
        @mutex.synchronize do
          @slots.each do |slot|
            unless slot.replica_of_mine?(@peer.id)
              @progress.delete(slot.id)
              next
            end
            progress = @progress[slot.id]?
            term, since = slot.synchronize { {slot.term, slot.held_since(@peer.id)} }
            if progress.nil? || progress.term != term || progress.since != since
              progress = @progress[slot.id] = Progress.new(term, since)
            end
            next if (progress.phase.stream? || (progress.phase.journal? && !progress.starting?)) && slot.log.last_seq == progress.sent && slot.settled == progress.sent_stored &&
                    # A backup has to know that it has everything since it became one.
                    (progress.sent_epoch >= epoch || !slot.backup?(@peer.id))

            # The replica knows that it has to be loaded, and doesn't serve this slot.
            next if progress.phase.load?
            if budget <= 0
              complete = false
              more = true
              next
            end

            section = slot.synchronize do
              next unless slot.role.primary? && slot.term == progress.term
              if progress.phase.probe?
                complete = false
                next {slot.log.last_seq, slot.log.last_term, slot.settled, Array(Entry).new, slot.committed}
              end
              entries = slot.log.after(progress.sent, max_bytes: budget)
              previous = slot.log.term_at(progress.sent)
              {progress.sent, previous, slot.settled, entries, slot.committed} if entries && previous
            end
            if section.nil?
              # The log doesn't go back that far, or the slot has just been handed over.
              progress.phase = Phase::Probe
              complete = false
              more = slot.role.primary?
              next
            end

            prev_seq, prev_term, stored, entries, committed = section
            entries.each { |entry| budget -= entry.bytes }
            progress.sent_stored = stored
            progress.sent_epoch = epoch
            if progress.phase.stream? || progress.phase.journal?
              progress.sent = prev_seq + entries.size
              if progress.sent < slot.log.last_seq
                complete = false
                more = true
              end
            end
            sections << [slot.id.to_i64, progress.term, prev_seq, prev_term, stored, entries.map(&.to_value.as(Value)), progress.starting?, progress.since, committed] of Value
            progress.starting = false
          end
        end
        {sections, complete, more}
      end

      # Returns whether to send something about this slot right away.
      private def handle(slot : Slot, status : String, seq : Int64, term : Int64) : Bool
        @mutex.synchronize do
          progress = @progress[slot.id]? || return false
          case status
          when "ok"
            was_probe = progress.phase.probe?
            progress.phase = Phase::Stream
            progress.sent = seq if was_probe
            slot.acknowledge(@peer.id, progress.term, seq, since: progress.since)
            @host.caught_up if was_probe
            was_probe
          when "journal"
            # This reply is from before the rest arrived.
            return false if progress.installed?
            was_probe = progress.phase.probe?
            progress.sent = seq if was_probe
            progress.phase = Phase::Journal
            load(slot)
            slot.acknowledge(@peer.id, progress.term, seq, complete: false, since: progress.since)
            was_probe
          when "mismatch"
            missing, journal_start = slot.synchronize do
              known = slot.log.term_at(seq) == term && slot.log.after(seq)
              {known ? slot.log.last_seq - seq : nil, (slot.settled if slot.log.term_at(slot.settled))}
            end
            urgent = slot.backup?(@peer.id) && journal_start && (missing.nil? || missing > MAX_CATCH_UP)
            if missing && !urgent
              progress.phase = Phase::Stream
              progress.sent = seq
              true
            elsif urgent && journal_start
              progress.phase = Phase::Journal
              progress.sent = journal_start
              progress.starting = true
              progress.installed = false
              true
            else
              progress.phase = Phase::Load
              load(slot)
              false
            end
          when "stale"
            progress.phase = Phase::Probe
            @host.outdated
            false
          else
            progress.phase = Phase::Probe
            false
          end
        end
      end

      private def load(slot : Slot) : Nil
        @loads.send(slot.id) if @queued_loads.add?(slot.id)
      rescue Channel::ClosedError
      end

      # Sends complete slots, one after the other, on a connection of their own.
      private def run_loads : Nil
        postponed = Deque({Int32, Int64}).new
        connection : Client? = nil
        until @closed.get
          id = next_load(postponed) || next
          slot = @slots[id]
          progress = @mutex.synchronize do
            @queued_loads.delete(id)
            @progress[id]?
          end
          next unless progress && slot.replica_of_mine?(@peer.id)
          seq = begin
            connection = @peers.connect(@peer) if connection.nil? || connection.closed?
            send_slot(connection, slot, progress.term, progress.since)
          rescue ex : IO::Error | ClientError
            connection.try(&.close)
            Log.warn { "Sending slot #{id} to #{@peer.id}: #{ex.message}" }
            sleep 100.milliseconds
            nil
          ensure
            slot.release(@peer.id)
          end
          @mutex.synchronize do
            if seq.nil?
              # A probe finds out where to go on from.
              progress.phase = Phase::Probe
            else
              progress.sent = Math.max(seq, progress.phase.journal? ? progress.sent : 0_i64)
              progress.phase = Phase::Stream
              progress.installed = true
            end
          end
          if seq
            slot.acknowledge(@peer.id, progress.term, seq, since: progress.since)
            @host.caught_up
          end
          wake
        end
      ensure
        connection.try(&.close)
      end

      # The next slot to send. One that only stands in for a copy that may come back has to
      # wait a little.
      private def next_load(postponed : Deque({Int32, Int64})) : Int32?
        if (first = postponed.first?) && (Cluster.clock >= first[1] || !@host.spare?(@slots[first[0]], @peer.id))
          return postponed.shift[0]
        end
        id = if first
               select
               when received = @loads.receive?
                 received
               when timeout(50.milliseconds)
                 nil
               end
             else
               @loads.receive?
             end
        return id if id.nil? || !@host.spare?(@slots[id], @peer.id)
        postponed << {id, Cluster.clock + @settings.replica_timeout.total_milliseconds.to_i64}
        nil
      end

      private def send_slot(connection : Client, slot : Slot, term : Int64, since : Int64) : Int64?
        io = IO::Memory.new(Math.max(1024, slot.snapshot_bytes))
        seq, last_term, stored, tail = slot.synchronize do
          return nil unless slot.role.primary? && slot.term == term
          slot.hold(@peer.id, slot.log.last_seq)
          Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, 2_u64)
          dumped_seq, dumped_term = slot.dump_cbor(io)
          {dumped_seq, dumped_term, slot.settled, slot.tail}
        end
        Wire::Codec.encode_value(tail.to_value, io)
        bytes = io.to_slice
        parts = Math.max(1, (bytes.size + LOAD_PART_BYTES - 1) // LOAD_PART_BYTES)
        transfer = Random.rand(Int64::MAX)

        parts.times do |part|
          offset = part * LOAD_PART_BYTES
          reply = connection.call(Wire::Request.new(
            "replica.load",
            value: bytes[offset, Math.min(LOAD_PART_BYTES, bytes.size - offset)],
            opts: Hash(String, Value){
              "from" => @self_id, "slot" => slot.id.to_i64, "term" => term, "transfer" => transfer,
              "part" => part.to_i64, "parts" => parts.to_i64, "seq" => seq, "last_term" => last_term, "stored" => stored,
              "since" => since,
            }
          ), forwarded: true, timeout: LOAD_TIMEOUT)
          return nil unless reply == "ok"
        end
        seq
      end
    end
  end
end
