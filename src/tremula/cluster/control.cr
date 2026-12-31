require "sync"
require "log"
require "../storage/object_storage"
require "../storage/plugin_store"
require "./manifest"
require "./settings"
require "./background"
require "./lease"
require "./planner"

module Tremula
  module Cluster
    Log = ::Log.for(self)

    # Publishes and follows the manifests of a cluster.
    #
    # There is only one manifest N+1, which is what makes a change based on N safe: of several
    # nodes that try, one succeeds, and the others start over from its result. It is always the one
    # that is created in the object store first, and nothing is in effect before that. So a node that
    # can reach the object store knows all there is to know.
    #
    # With three or more voters, a majority of them agrees on it before that (`Council`). This makes
    # sure that whoever loses something by it has stopped by then.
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
      @mutex = Sync::Mutex.new

      def self.name(epoch : Int64) : String
        "#{PREFIX}#{epoch.to_s.rjust(16, '0')}"
      end

      # Opens the cluster in `storage`, and creates it with `settings` if there is none.
      def self.open(storage : Storage::ObjectStorage, settings : Settings) : Control
        storage.formats = settings.formats
        loop do
          if manifest = latest(storage)
            settings.check_format(manifest.format)
            storage.format = manifest.format
            return new(storage, manifest)
          end
          storage.format = settings.initial_format
          settings.check_format(storage.format)
          first = Manifest.new(
            slots: Array.new(settings.slots) { Assignment.new },
            replication_factor: settings.replication_factor || 2,
            default_depth: settings.default_depth,
            lease_ttl_ms: settings.lease_ttl.total_milliseconds.to_i64,
            rules: settings.depth_rules.dup,
            epoch: 1_i64,
            author: Random::Secure.hex(8),
            failover_ms: settings.failover_timeout.total_milliseconds.to_i64,
            format: storage.format,
            plugins: settings.classes.plugins,
          )
          store = Storage::PluginStore.new(storage)
          settings.classes.each_blob { |bytes| first.uploads[Storage::PluginStore.digest(bytes)] = store.put(bytes) }
          return new(storage, first) if storage.create(name(1_i64), first.encode)
        end
      end

      def self.latest(storage : Storage::ObjectStorage) : Manifest?
        3.times do
          newest = storage.list(PREFIX).last? || return
          if bytes = storage.get?(newest)
            return Manifest.decode(bytes)
          end
        end
        raise Error.new("The cluster manifest disappears while it is being read")
      end

      # How many failed nodes this one has replaced by others.
      getter failovers = Failovers.new

      class Failovers
        @value = Atomic(Int64).new(0_i64)

        def add(count : Int64) : Nil
          @value.add(count)
        end

        def value : Int64
          @value.get
        end
      end

      # Who takes part in decisions. Set by the node that this belongs to.
      property council : Council?
      # Called whenever there is a new manifest.
      property on_install : Proc(Nil)?

      # Called if this node can't go on, because there is something that it doesn't understand.
      property on_unknown : Proc(Storage::FormatError, Nil)?

      # Has to be called with errors that would otherwise only be logged.
      def note(ex : Exception) : Nil
        @on_unknown.try(&.call(ex)) if ex.is_a?(Storage::FormatError)
      end

      # A node that hasn't looked for longer than this could try to create a manifest that has
      # been deleted long ago.
      MAX_BLIND_MS = 120_000

      def initialize(@storage : Storage::ObjectStorage, @manifest : Manifest)
        @listed_at = Cluster.clock
      end

      # For how many milliseconds this node hasn't been able to reach the object store.
      def outage : Int64
        @storage.outage.total_milliseconds.to_i64
      end

      # Sends a small read if an open transfer looks overdue, so one slow upload isn't taken for an outage.
      def probe : Nil
        @storage.probe if @storage.slow_open?
      end

      def manifest : Manifest
        @manifest
      end

      # Puts a manifest from the object store into effect, unless there is a newer one.
      def install(manifest : Manifest) : Nil
        newer = @mutex.synchronize do
          next false unless manifest.epoch > @manifest.epoch
          count_failovers(manifest)
          @manifest = manifest
          true
        end
        @on_install.try(&.call) if newer
      end

      # Here, because another node may be the one that finishes and publishes what this one has proposed.
      private def count_failovers(manifest : Manifest) : Nil
        return unless id = @council.try(&.id)
        return unless manifest.proposer == id
        count = manifest.nodes.count { |other, node| other != id && node.suspended && node.since == manifest.epoch }
        @failovers.add(count.to_i64) if count > 0
      end

      # Catches up with the manifests of others. Returns the current one.
      def refresh : Manifest
        return relist if Cluster.clock - @listed_at > 60_000
        while bytes = @storage.get?(Control.name(@manifest.epoch + 1))
          install(Manifest.decode(bytes))
        end
        @manifest
      end

      # Like `refresh`, but certain to find the latest manifest even after a long pause.
      def relist : Manifest
        latest = Control.latest(@storage) || raise Error.new("The cluster manifest is gone")
        @listed_at = Cluster.clock
        install(latest)
        @manifest
      end

      # Forgets what this node knew, and starts over with what is in the object store.
      def reload : Manifest
        latest = Control.latest(@storage) || raise Error.new("The cluster manifest is gone")
        @listed_at = Cluster.clock
        @mutex.synchronize { @manifest = latest }
      end

      # Yields a copy of the latest manifest and publishes it if the block returns true.
      # The block runs again if another node publishes first. Returns the manifest in
      # effect, which includes the change unless the block returned false.
      #
      # With `once`, it doesn't try again if another node was faster.
      def update(once : Bool = false, & : Manifest -> Bool) : Manifest
        attempt = 0
        loop do
          relist if Cluster.clock - @listed_at > MAX_BLIND_MS
          base = @manifest
          draft = base.copy
          return base unless yield draft
          sign(draft, base)
          if base.voters.size >= MIN_COUNCIL && (council = @council)
            decided = council.decide(base, draft)
            # The others may have agreed on something else before this.
            return decided if publish_first(decided) && decided.author == draft.author
          else
            @council.try(&.end_permits(base, draft))
            return draft if publish_first(draft)
          end
          return @manifest if once
          attempt += 1
          sleep Random.rand(1..(4 << Math.min(attempt, 6))).milliseconds
        end
      end

      # Publishes a change that nobody loses anything by, so nobody else has to agree. Returns false if
      # there is nothing to change, or if another node was faster.
      def change_own(& : Manifest -> Bool) : Bool
        base = relist
        draft = base.copy
        return false unless yield draft
        sign(draft, base)
        publish_first(draft)
      end

      # From this many voters on, a majority is left when one of them fails.
      MIN_COUNCIL = 3

      # Like `update`, for when the nodes can't get a majority to decide. It is enough to know
      # that no others can: because they have withdrawn, have agreed to it, or are in `gone`,
      # which means that their leases were ended. The object store decides instead. Nodes in
      # `gone` are removed.
      #
      # With `after`, the voters that can't be reached don't matter either, but only if that is still
      # the latest manifest. Otherwise, there is a majority somewhere that goes on.
      def arbitrate(gone : Set(String) = Set(String).new, after : Int64? = nil, & : Manifest -> Nil) : Manifest
        council = @council || raise Error.new("This node has no council")
        base = relist
        raise NoQuorum.new("Others have gone on with manifest #{base.epoch}") if after && base.epoch != after
        draft = council.seal(base, gone, force: !after.nil?)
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
        install(draft)
        @council.try(&.announce(draft))
        true
      end

      # Returns false if there is another one with this number.
      private def publish(draft : Manifest) : Bool
        name = Control.name(draft.epoch)
        bytes = draft.encode
        failure : Exception? = nil
        4.times do |attempt|
          sleep (50 << attempt).milliseconds if failure
          begin
            # Nodes that don't know the format any more shouldn't be able to read it.
            return true if @storage.create(name, bytes, format: draft.format)
            # It may be the same one, from an attempt that seemed to fail, or from another node.
            existing = @storage.get?(name) || return false
            return Manifest.decode(existing).author == draft.author
          rescue ex : Storage::FormatError
            raise ex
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
