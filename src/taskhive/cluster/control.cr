require "log"
require "../storage/object_storage"
require "./manifest"
require "./settings"
require "./background"
require "./lease"
require "./planner"

module TaskHive
  module Cluster
    Log = ::Log.for(self)

    # Publishes and follows the manifests of a cluster.
    #
    # There is only one manifest N+1, which is what makes a change based on N safe: of several
    # nodes that try, one succeeds, and the others start over from its result. With three or
    # more voters, a majority of them decides which one it is (`Council`). It is in effect at
    # once, and in the object store soon after that, but always before N+2 is decided. So a
    # node that only knows the object store can be behind by one.
    #
    # Otherwise, it is the one that is created in the object store first.
    class Control
      PREFIX = "manifest/"
      # How many manifests are always kept.
      KEEP = 100

      # Raised if it isn't known whether a change was published.
      class UnknownOutcome < Error
      end

      @manifest : Manifest
      @listed_at : Int64
      # The last manifest that was found to be old, and when.
      @outdated : {String, Int64}?
      @mutex = Mutex.new

      def self.name(epoch : Int64) : String
        "#{PREFIX}#{epoch.to_s.rjust(16, '0')}"
      end

      # Opens the cluster in `storage`, and creates it with `settings` if there is none.
      def self.open(storage : Storage::ObjectStorage, settings : Settings) : Control
        loop do
          if manifest = latest(storage)
            return new(storage, manifest)
          end
          first = Manifest.new(
            slots: Array.new(settings.slots) { Assignment.new },
            replication_factor: settings.replication_factor || 2,
            default_depth: settings.default_depth,
            lease_ttl_ms: settings.lease_ttl.total_milliseconds.to_i64,
            rules: settings.depth_rules.dup,
            epoch: 1_i64,
            author: Random::Secure.hex(8),
            failover_ms: settings.failover_timeout.total_milliseconds.to_i64,
          )
          return new(storage, first) if storage.create(name(1_i64), first.encode)
        end
      end

      def self.latest(storage : Storage::ObjectStorage) : Manifest?
        3.times do
          newest = storage.list(PREFIX).last? || return nil
          if bytes = storage.get?(newest)
            return Manifest.decode(bytes)
          end
        end
        raise Error.new("The cluster manifest disappears while it is being read")
      end

      # Who takes part in decisions. Set by the node that this belongs to.
      property council : Council?
      # Called whenever there is a new manifest.
      property on_install : Proc(Nil)?

      # The latest epoch that is certainly in the object store.
      @stored_epoch : Atomic(Int64)
      @storing = Mutex.new

      # A node that hasn't looked for longer than this could try to create a manifest that has
      # been deleted long ago.
      MAX_BLIND_MS = 120_000

      def initialize(@storage : Storage::ObjectStorage, @manifest : Manifest)
        @listed_at = Cluster.clock
        @stored_epoch = Atomic(Int64).new(@manifest.epoch)
      end

      def manifest : Manifest
        @manifest
      end

      # Puts a manifest that was decided into effect, unless there is a newer one.
      def install(manifest : Manifest, stored : Bool) : Nil
        newer = @mutex.synchronize do
          next false unless manifest.epoch > @manifest.epoch
          @manifest = manifest
          true
        end
        @stored_epoch.max(manifest.epoch) if stored
        @on_install.try(&.call) if newer
      end

      # Whether all that is in effect is also in the object store.
      def stored? : Bool
        @stored_epoch.get >= @manifest.epoch
      end

      # Catches up with the manifests of others. Returns the current one.
      def refresh : Manifest
        return relist if Cluster.clock - @listed_at > 60_000
        while bytes = @storage.get?(Control.name(@manifest.epoch + 1))
          install(Manifest.decode(bytes), stored: true)
        end
        @manifest
      end

      # Like `refresh`, but certain to find the latest manifest even after a long pause.
      def relist : Manifest
        latest = Control.latest(@storage) || raise Error.new("The cluster manifest is gone")
        @listed_at = Cluster.clock
        install(latest, stored: true)
        @manifest
      end

      # Forgets what this node knew, and starts over with what is in the object store.
      def reload : Manifest
        latest = Control.latest(@storage) || raise Error.new("The cluster manifest is gone")
        @listed_at = Cluster.clock
        @stored_epoch.set(latest.epoch)
        @mutex.synchronize { @manifest = latest }
      end

      # Yields a copy of the latest manifest and publishes it if the block returns true.
      # The block runs again if another node publishes first. Returns the manifest in
      # effect, which includes the change unless the block returned false.
      #
      # Unless told not to `wait`, this returns once the change is in the object store. With
      # `once`, it doesn't try again if another node was faster.
      def update(wait : Bool = true, once : Bool = false, & : Manifest -> Bool) : Manifest
        attempt = 0
        loop do
          relist if Cluster.clock - @listed_at > MAX_BLIND_MS
          base = @manifest
          store(base)
          draft = base.copy
          return base unless yield draft
          sign(draft, base)
          if base.voters.size >= MIN_COUNCIL && (council = @council)
            decided = council.decide(base, draft)
            install(decided, stored: false)
            council.announce(decided, stored: false)
            if decided.author == draft.author
              wait ? store(decided) : store_later(decided)
              return decided
            end
          else
            @council.try(&.end_permits(base, draft))
            return draft if publish_first(draft)
          end
          return @manifest if once
          attempt += 1
          sleep Random.rand(1..(4 << Math.min(attempt, 6))).milliseconds
        end
      end

      # From this many voters on, a majority is left when one of them fails.
      MIN_COUNCIL = 3

      # Like `update`, for when the nodes can't get a majority to decide. It is enough to know
      # that no others can: because they have withdrawn, have agreed to it, or are in `gone`,
      # which means that their leases were ended. The object store decides instead. Nodes in
      # `gone` are removed.
      def arbitrate(gone : Set(String) = Set(String).new, & : Manifest -> Nil) : Manifest
        council = @council || raise Error.new("This node has no council")
        store(@manifest)
        base = relist
        draft = council.seal(base, gone)
        if draft.nil?
          draft = base.copy
          Planner.bury(draft, gone) unless gone.empty?
          yield draft
          sign(draft, base)
        end
        return draft if publish_first(draft)
        raise NoQuorum.new("Another node was faster to publish manifest #{draft.epoch}")
      end

      private def sign(draft : Manifest, base : Manifest) : Nil
        draft.epoch = base.epoch + 1
        draft.note_changes(base)
        draft.author = Random::Secure.hex(8)
        draft.proposer = @council.try(&.id) || ""
      end

      # Publishes a manifest that isn't in effect before that.
      private def publish_first(draft : Manifest) : Bool
        unless publish(draft)
          relist
          return false
        end
        install(draft, stored: true)
        @council.try(&.announce(draft, stored: true))
        true
      end

      # Makes sure that a manifest that is in effect is in the object store.
      private def store(manifest : Manifest) : Nil
        return if @stored_epoch.get >= manifest.epoch
        @storing.synchronize do
          return if @stored_epoch.get >= manifest.epoch
          unless publish(manifest)
            existing = @storage.get?(Control.name(manifest.epoch))
            # Others can only have decided something else after the lease of this node ended.
            if existing && Manifest.decode(existing).author != manifest.author
              raise Lease::Revoked.new("Manifest #{manifest.epoch} was replaced by another one")
            end
          end
          @stored_epoch.max(manifest.epoch)
        end
        @council.try(&.announce(manifest, stored: true))
      end

      private def store_later(manifest : Manifest) : Nil
        Background.start do
          store(manifest)
        rescue ex
          # It is tried again before anything that depends on it.
          Log.warn { "Storing manifest #{manifest.epoch}: #{ex.message}" }
        end
      end

      # Tries again to store what is in effect, if that failed or its author is gone.
      def store_current : Nil
        store(@manifest)
      end

      private def publish(draft : Manifest) : Bool
        name = Control.name(draft.epoch)
        bytes = draft.encode
        failure : Exception? = nil
        4.times do |attempt|
          sleep (50 << attempt).milliseconds if failure
          begin
            return true if @storage.create(name, bytes)
            # It may have been created by an attempt of ours that seemed to fail.
            return false if failure.nil?
            existing = @storage.get?(name) || return false
            return Manifest.decode(existing).author == draft.author
          rescue ex
            failure = ex
          end
        end
        raise UnknownOutcome.new("Could not publish cluster manifest #{draft.epoch}: #{failure.try(&.message)}")
      end

      # Deletes manifests that no node can need any more.
      #
      # Of a manifest that is gone, a node that is behind could create another version. So one
      # is only deleted if it was already old for longer than a node goes without listing them.
      def prune(now : Int64 = Cluster.clock) : Nil
        names = @storage.list(PREFIX)
        return if names.size <= KEEP
        if outdated = @outdated
          last, since = outdated
          return if now - since <= MAX_BLIND_MS * 2
          @storage.delete(names[0...-KEEP].select { |name| name <= last })
        end
        @outdated = {names[-KEEP - 1], now}
      end
    end
  end
end
