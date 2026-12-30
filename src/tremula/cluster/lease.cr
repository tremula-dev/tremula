require "../storage/object_storage"
require "tremula/wire/codec"
require "./settings"

module Tremula
  module Cluster
    # Proof that a node is alive, which it renews by creating numbered objects.
    #
    # Whoever wants to take over from a node waits until its newest object has been there
    # for longer than the lease lasts, and then creates the next one itself. If that
    # succeeds, the node can't renew its lease any more, and knows that the previous one has
    # run out. So the clocks of nodes may differ, as long as they run at the same speed.
    class Lease
      PREFIX = "leases/"
      # Old objects stay for a while, so that a delayed takeover can't recreate one.
      KEEP = 32

      # Raised when another node has ended the lease.
      class Revoked < Error
      end

      def self.name(id : String, seq : Int64) : String
        "#{PREFIX}#{id}/#{seq.to_s.rjust(12, '0')}"
      end

      # `{id, seq}` of an object name.
      def self.parse(name : String) : {String, Int64}?
        id, separator, seq = name.lchop(PREFIX).rpartition('/')
        number = seq.to_i64?
        {id, number} if number && !separator.empty?
      end

      getter id : String

      @seq = 0_i64
      @valid_until = Atomic(Int64).new(0_i64)
      # When the first attempt to create the next object started.
      @attempted_at : Int64? = nil

      def initialize(@storage : Storage::ObjectStorage, @id : String, @ttl_ms : Int64)
      end

      def valid? : Bool
        Cluster.clock < @valid_until.get
      end

      def valid_until : Int64
        @valid_until.get
      end

      # Whether it is being renewed as usual.
      def healthy? : Bool
        @valid_until.get - Cluster.clock > @ttl_ms // 2
      end

      # Whether it has been impossible to renew it for so long that it may end soon.
      def ailing? : Bool
        @valid_until.get - Cluster.clock < @ttl_ms // 3
      end

      # Extends the lease, counting from when the renewal started. If it had run out
      # already, the block runs first, to find out whether the node has been replaced.
      def renew(& : ->) : Nil
        started = (@attempted_at ||= Cluster.clock)
        name = Lease.name(@id, @seq + 1)
        unless @storage.create(name, @id.to_slice)
          # Either ours, from an attempt that seemed to fail, or that of another node.
          content = @storage.get?(name)
          raise Revoked.new("The lease of node #{@id} was ended by another node") unless content == @id.to_slice
        end
        @seq += 1
        @attempted_at = nil
        yield unless valid?
        @valid_until.set(started + @ttl_ms)
        if @seq > KEEP
          @storage.delete([Lease.name(@id, @seq - KEEP)]) rescue nil
        end
      end

      # Stops acting on the lease, without telling anyone.
      def abandon : Nil
        @valid_until.set(0_i64)
      end

      # Removes all traces of it. The node must not be in the manifest any more.
      def release : Nil
        abandon
        @storage.delete(@storage.list("#{PREFIX}#{@id}/"))
      end
    end

    # Finds the nodes whose leases have run out.
    class LeaseWatch
      private record Sighting, seq : Int64, since : Int64

      ORPHAN_AGE_MS = 3_600_000_i64
      # What a lease says that was ended by another node.
      REVOKED = "revoked"
      # The same, but by the next run of the node, which has returned what was in its journal.
      RETURNED = "returned"

      @patience : Int64
      @seen = Hash(String, Sighting).new
      # When leases of nodes that aren't in the cluster were first seen.
      @orphans = Hash(String, Int64).new
      # The nodes whose leases were ended here. That can't be undone.
      @revoked = Set(String).new
      @returned = Set(String).new
      @mutex = Sync::Mutex.new(:reentrant)

      def initialize(@storage : Storage::ObjectStorage, ttl_ms : Int64)
        # Some extra time makes up for clocks that don't run at quite the same speed.
        @patience = ttl_ms + ttl_ms // 4 + 100
      end

      # Looks at the leases of the nodes `ids`.
      def observe(ids : Enumerable(String)) : Nil
        @mutex.synchronize do
          newest = Hash(String, Int64).new(0_i64)
          @storage.list(Lease::PREFIX).each do |name|
            id, seq = Lease.parse(name) || next
            newest[id] = Math.max(newest[id], seq)
          end
          now = Cluster.clock
          @seen.select! { |id, _| ids.includes?(id) }
          @revoked.select! { |id| ids.includes?(id) }
          @returned.select! { |id| ids.includes?(id) }
          ids.each do |id|
            seq = newest[id]
            @seen[id] = Sighting.new(seq, now) unless @seen[id]?.try(&.seq) == seq
          end
        end
      end

      # Whether the lease has run out, and that `longer` ago, in ms.
      def expired?(id : String, longer : Int64 = 0_i64) : Bool
        @mutex.synchronize do
          sighting = @seen[id]? || return false
          Cluster.clock - sighting.since > @patience + longer
        end
      end

      # Ends an expired lease. Returns false if the node turns out to be alive.
      def revoke(id : String, longer : Int64 = 0_i64) : Bool
        @mutex.synchronize do
          return true if @revoked.includes?(id)
          return !!@revoked.add(id) if ended?(id)
          return false unless expired?(id, longer)
          seq = @seen[id].seq
          return false unless newest(id) == seq
          return false unless @storage.create(Lease.name(id, seq + 1), REVOKED.to_slice)
          # If old objects were deleted in the meantime, this one may not be the newest.
          return false unless newest(id) == seq + 1
          @revoked << id
          true
        end
      end

      # Ends the lease of a former run of this node, which certainly isn't running any more. Has to be
      # called after everything it had is where others find it.
      def bury(id : String) : Nil
        @mutex.synchronize do
          until returned?(id)
            seq = newest(id)
            # Without a lease, it isn't in the cluster any more.
            return if seq == 0
            @storage.create(Lease.name(id, seq + 1), RETURNED.to_slice)
          end
          @revoked << id
        end
      end

      # Whether nothing that the node had is missing any more, because it has been started again.
      def returned?(id : String) : Bool
        @mutex.synchronize do
          return true if @returned.includes?(id)
          return false unless last_word(id) == RETURNED.to_slice
          @returned << id
          true
        end
      end

      private def last_word(id : String) : Bytes?
        seq = newest(id)
        @storage.get?(Lease.name(id, seq)) if seq > 0
      end

      # Whether another node has ended the lease, which it only does when it has run out, or when the
      # node is gone.
      def ended?(id : String) : Bool
        @mutex.synchronize do
          return true if @revoked.includes?(id)
          last_word(id).in?(REVOKED.to_slice, RETURNED.to_slice)
        end
      end

      def revoked?(id : String) : Bool
        @mutex.synchronize do
          @revoked.includes?(id)
        end
      end

      private def newest(id : String) : Int64
        @storage.list("#{Lease::PREFIX}#{id}/").compact_map { |name| Lease.parse(name).try(&.[1]) }.max? || 0_i64
      end

      # Deletes the leases of nodes that left the cluster long ago.
      def prune(ids : Enumerable(String)) : Nil
        @mutex.synchronize do
          now = Cluster.clock
          stale = Hash(String, Array(String)).new
          @storage.list(Lease::PREFIX).each do |name|
            id, _ = Lease.parse(name) || next
            next if ids.includes?(id)
            (stale[id] ||= Array(String).new) << name
          end
          @orphans.select! { |id, _| stale.has_key?(id) }
          stale.each do |id, names|
            since = @orphans[id] ||= now
            @storage.delete(names) if now - since > ORPHAN_AGE_MS
          end
        end
      end
    end
  end
end
