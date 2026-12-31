require "../cluster/control"
require "../cluster/slot"
require "../commands/dispatcher"
require "../engine"
require "../pubsub"
require "./plugin_store"
require "./slot_store"

module Tremula
  module Storage
    # Copies of all data of a cluster, usually in another bucket.
    #
    # A backup is read from the object store, so it needs no running node and doesn't slow any down. It has
    # everything that was confirmed as `durable` before it was started. Each slot is as it was at one
    # moment, but not all at the same one.
    #
    # It exists once its index does, which is written last. The data is kept as it is: the last snapshot of
    # each slot, and the writes after that. With it are the components and settings of all plugins.
    class Backup
      Log = ::Log.for(self)

      PREFIX = "backup/"
      # How many slots are in memory at the same time.
      SLOTS = 16
      # What never got an index may still be written to for this long.
      ABANDONED = 1.day
      TIME      = "%Y%m%dT%H%M%SZ"

      # What there is to know about a backup.
      record Info, name : String, created_at : Time, version : String, manifest : Cluster::Manifest, slots : Hash(Int32, Int64), skipped : Array(Int32), lacking : Array(String) = Array(String).new do
        # Whether it has everything. `lacking` are the hashes of components and settings of plugins.
        def complete? : Bool
          @skipped.empty? && @lacking.empty?
        end

        # How large the data is, encoded.
        def bytes : Int64
          @slots.each_value.sum(0_i64)
        end

        def to_value : Value
          slots = @slots.map { |id, size| ([id.to_i64, size] of Value).as(Value) }
          parts = [@created_at, @version, @manifest.encode, slots, @skipped.map(&.to_i64.as(Value))] of Value
          parts << @lacking.map(&.as(Value)) unless @lacking.empty?
          parts
        end

        def self.from_value(name : String, value : Value) : Info
          created_at, version, manifest, slots, skipped = parts = value.as(Array(Value))
          Format.limit!("The index of backup #{name}", parts.size, 6)
          lacking = parts[5]?.as?(Array(Value)).try(&.map(&.as(String))) || Array(String).new
          sizes = slots.as(Array(Value)).to_h do |item|
            id, size = item.as(Array(Value))
            {id.as(Int64).to_i32, size.as(Int64)}
          end
          new(name, created_at.as(Time), version.as(String), Cluster::Manifest.decode(manifest.as(Bytes)), sizes, skipped.as(Array(Value)).map(&.as(Int64).to_i32), lacking)
        end
      end

      # `target` is where the backups are.
      def initialize(@target : ObjectStorage)
      end

      private def index_name(name : String) : String
        "#{PREFIX}#{name}/index"
      end

      private def slot_name(name : String, slot : Int32) : String
        "#{PREFIX}#{name}/slots/#{slot.to_s.rjust(6, '0')}"
      end

      private def plugins_of(name : String) : PluginStore
        PluginStore.new(@target, "#{PREFIX}#{name}/#{PluginStore::PREFIX}")
      end

      # Makes a backup of the cluster in `source`. Fails if anything there is damaged. With `skip_damaged`,
      # it goes on without these slots.
      def create(source : ObjectStorage, name : String = Time.utc.to_s(TIME), skip_damaged : Bool = false) : Info
        unless name.matches?(/\A[A-Za-z0-9][A-Za-z0-9._-]{0,99}\z/)
          raise ArgumentError.new("A backup needs a name of letters, digits, dots, dashes, and underscores, not #{name.inspect}")
        end
        raise ArgumentError.new("There is a backup #{name} already") if exists?(name)
        leftover = @target.list("#{PREFIX}#{name}/")
        @target.delete(leftover) unless leftover.empty?
        started = Time.utc
        manifest = Cluster::Control.latest(source) || raise ArgumentError.new("There is no cluster in #{source.label}")
        @target.format = source.format = manifest.format
        store = SlotStore.new(source)
        sizes = Hash(Int32, Int64).new
        skipped = Array(Int32).new

        (0...manifest.slot_count).each_slice(SLOTS) do |ids|
          found = store.recover(ids.to_set)
          ids.each do |id|
            slot = found[id]?
            if slot.nil?
              raise DamagedError.new("Slot #{id} is damaged, so the backup would not be complete") unless skip_damaged
              skipped << id
            elsif slot.has_state? || !slot.entries.empty?
              data = encode_slot(slot)
              raise ArgumentError.new("There is already something with the name #{name}") unless @target.create(slot_name(name, id), data)
              sizes[id] = data.size.to_i64
            end
          end
        end
        # The number of slots never changes, but the rules may have.
        format, manifest = manifest.format, Cluster::Control.latest(source) || manifest
        # Something new may be in what was just stored as something old.
        raise ArgumentError.new("The cluster was upgraded to format #{manifest.format} in the meantime. Start the backup again") unless manifest.format == format
        manifest, lacking = collect_plugins(source, manifest, plugins_of(name), skip_damaged)
        info = Info.new(name, started, VERSION, portable(manifest), sizes, skipped, lacking)
        @target.create(index_name(name), Wire::Codec.encode_value(info.to_value))
        info
      end

      # Copies what the plugins need. They may be changed or detached meanwhile, so that some of it is deleted. Then it is what
      # there is now that counts. Returns the manifest that the copies belong to, and the hashes of what is missing.
      private def collect_plugins(source : ObjectStorage, manifest : Cluster::Manifest, to : PluginStore, skip_damaged : Bool) : {Cluster::Manifest, Array(String)}
        loop do
          lacking = Hash(String, String).new
          copy_plugins(manifest, PluginStore.new(source), to) { |hash, problem| lacking[hash] = problem }
          return {manifest, Array(String).new} if lacking.empty?
          latest = Cluster::Control.latest(source) || manifest
          if lacking.each_key.all? { |hash| latest.uploads[hash]? == manifest.uploads[hash]? }
            raise DamagedError.new("A plugin can't be copied: #{lacking.first_value}") unless skip_damaged
            lacking.each_value { |problem| Log.warn { "A plugin is left out: #{problem}" } }
            return {manifest, lacking.keys}
          end
          raise ArgumentError.new("The cluster was upgraded to format #{latest.format} in the meantime. Start the backup again") unless latest.format == manifest.format
          manifest = latest
        end
      end

      # Yields the hashes of what can't be copied, and why not.
      private def copy_plugins(manifest : Cluster::Manifest, from : PluginStore, to : PluginStore, & : String, String ->) : Nil
        manifest.blobs.each do |hash|
          name = manifest.uploads[hash]? || raise PluginStore::MissingError.new("The cluster doesn't know where #{hash} is")
          to.write(name, from.get(name))
        rescue ex : DamagedError | PluginStore::MissingError
          yield hash, ex.message || ""
        end
      end

      # The settings of a cluster without its nodes and its secret.
      private def portable(manifest : Cluster::Manifest) : Cluster::Manifest
        Cluster::Manifest.new(
          Array.new(manifest.slot_count) { Cluster::Assignment.new }, manifest.replication_factor, manifest.default_depth, manifest.lease_ttl_ms,
          manifest.rules, secret: "", indexes: manifest.indexes, failover_ms: manifest.failover_ms, format: manifest.format, plugins: manifest.plugins,
          former: manifest.former, sole: manifest.plugins.empty? ? "" : nil, uploads: manifest.uploads
        )
      end

      private def encode_slot(slot : SlotStore::Recovered) : Bytes
        io = IO::Memory.new
        Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, 4_u64)
        if raw = slot.raw_state
          io.write(raw)
        else
          Wire::Codec.encode_value(slot.state, io)
        end
        Wire::Codec.encode_value(slot.seq, io)
        Wire::Codec.encode_value(slot.term, io)
        Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, slot.entries.size.to_u64)
        slot.entries.each { |entry| Wire::Codec.encode_value(entry.to_value, io) }
        io.to_slice
      end

      private def read_slot(name : String, id : Int32) : SlotStore::Recovered
        bytes = @target.get?(slot_name(name, id)) || raise DamagedError.new("Slot #{id} of backup #{name} is missing")
        state, seq, term, entries = parts = Wire::Codec.decode_value(bytes).as(Array(Value))
        Format.limit!("Slot #{id} of backup #{name}", parts.size, 4)
        seq = seq.as(Int64)
        later = entries.as(Array(Value)).map_with_index(1) { |raw, i| Cluster::Entry.from_value(seq + i, raw) }
        SlotStore::Recovered.new(state, seq, term.as(Int64), later, seq + later.size)
      end

      def exists?(name : String) : Bool
        @target.list(index_name(name)).includes?(index_name(name))
      end

      # All complete backups, the oldest first.
      def list : Array(Info)
        names = @target.list(PREFIX).compact_map(&.lchop(PREFIX).rchop?("/index"))
        names.compact_map { |name| info?(name) }.sort_by!(&.created_at)
      end

      private def info?(name : String) : Info?
        @target.get?(index_name(name)).try { |bytes| Info.from_value(name, Wire::Codec.decode_value(bytes)) }
      end

      # The backup with this name.
      def info(name : String) : Info
        info?(name) || raise ArgumentError.new("There is no backup #{name.inspect} in #{@target.label}")
      end

      # The last backup that was started at `time` or before.
      def latest(time : Time = Time.utc) : Info
        list.reverse_each.find { |info| info.created_at <= time } || raise ArgumentError.new("There is no backup from #{time} or before in #{@target.label}")
      end

      # Reads all of a backup, and raises if anything is missing or damaged. Returns the number of writes that
      # come after the snapshots.
      def verify(info : Info) : Int64
        plugins = plugins_of(info.name)
        info.manifest.blobs.each do |hash|
          plugins.get(info.manifest.uploads[hash]? || raise DamagedError.new("Backup #{info.name} lacks #{hash}")) unless info.lacking.includes?(hash)
        end
        info.slots.keys.sum(0_i64) { |id| read_slot(info.name, id).entries.size.to_i64 }
      end

      # Deletes all but the last `keep` complete backups, and what is left of interrupted ones. Returns the
      # names of those that were deleted.
      def prune(keep : Int32, now : Time = Time.utc) : Array(String)
        raise ArgumentError.new("At least one backup has to be kept") if keep < 1
        all_indexed = list
        full = all_indexed.select(&.complete?)
        kept = if full.empty?
                 all_indexed.last(keep).map(&.name).to_set
               else
                 retained = full.last(keep)
                 oldest_kept = retained.first.created_at
                 names = retained.map(&.name).to_set
                 all_indexed.each { |info| names << info.name if !info.complete? && info.created_at >= oldest_kept }
                 names
               end
        gone = all_indexed.reject { |info| kept.includes?(info.name) }.map(&.name)
        # Without it, nobody takes the rest for a backup.
        @target.delete(gone.map { |name| index_name(name) })
        known = all_indexed.map(&.name).to_set
        objects = @target.list(PREFIX).group_by { |object| object.lchop(PREFIX).partition('/')[0] }
        objects.each do |name, all|
          next if !gone.includes?(name) && (known.includes?(name) || !abandoned?(name, now))
          gone << name unless gone.includes?(name)
          @target.delete(all)
        end
        gone
      end

      # Only what has its time as its name can be judged.
      private def abandoned?(name : String, now : Time) : Bool
        now - Time.parse_utc(name, TIME) > ABANDONED
      rescue Time::Format::Error
        false
      end

      # Makes a new cluster in `into`, which must be empty, with the data of a backup. The data can be divided
      # into another number of slots, or in another way. It stays in its format, unless `newest_format` is true.
      # What was attached to objects still is, but nothing is checked here (see `check`). Returns the manifest of the
      # cluster.
      def restore(
        info : Info, into : ObjectStorage, slots : Int32? = nil, default_depth : Int32? = nil, rules : Hash(String, Int32)? = nil,
        newest_format : Bool = false,
      ) : Cluster::Manifest
        raise ArgumentError.new("#{into.label} isn't empty. Restoring needs a new place") unless into.list("").empty?
        source = info.manifest
        count = slots || source.slot_count
        raise ArgumentError.new("slots must be from 1 to 65536, not #{count}") unless 1 <= count <= 65_536
        # Until someone upgrades the cluster, it is still possible to use an older version.
        into.format = newest_format ? into.formats.end : source.format.clamp(into.formats)
        copy_plugins(source, plugins_of(info.name), PluginStore.new(into)) { |_, problem| Log.warn { "A plugin is left out: #{problem}" } }
        router = ShardRouter.new(count, default_depth || source.default_depth, rules || source.rules)
        same_roots = router.default_depth == source.default_depth && router.rules == source.rules
        store = SlotStore.new(into)

        # The slot of an ownership root is its hash modulo the number of slots. So what is in slot `a` of N can
        # only get into slot `b` of M if both are the same modulo any common divisor of N and M.
        groups = same_roots ? source.slot_count.gcd(count) : 1
        engine = Engine.new(shard_count: source.slot_count, default_depth: source.default_depth, depth_rules: source.rules)
        groups.times do |group|
          division = Division.new(router, engine.router)
          (group...source.slot_count).step(groups) do |id|
            division.add(replay(engine, read_slot(info.name, id), id)) if info.slots.has_key?(id)
          end
          division.each do |id, state|
            store.write_snapshot(id, 1_i64, 1_i64, 0_i64, 1_i64, state)
          end
        end

        assignments = Array.new(count) { Cluster::Assignment.new(term: 1_i64) }
        manifest = Cluster::Manifest.new(
          assignments, source.replication_factor, router.default_depth, source.lease_ttl_ms, router.rules, indexes: source.indexes,
          epoch: 1_i64, author: Random::Secure.hex(8), failover_ms: source.failover_ms, format: into.format, plugins: source.plugins,
          former: source.former, sole: source.sole, uploads: source.uploads
        )
        # Before this, there is no cluster.
        raise ArgumentError.new("Someone else has made a cluster in #{into.label}") unless into.create(Cluster::Control.name(1_i64), manifest.encode)
        manifest
      end

      # What the gates of a cluster say about its data.
      record Check, checked : Int64, refused : Int64, failed : Int64, problems : Array(Value)

      # Asks all gates that check changes about every object in `store`, which no node may use yet. That is the same as
      # what `gate.check` does in a running cluster. Gates that `classes` lacks count as failed for each of their objects.
      # Describes up to `examples` problems.
      def self.check(store : ObjectStorage, manifest : Cluster::Manifest, classes : Objects::Classes, examples : Int32 = 20) : Check
        checked = refused = failed = 0_i64
        problems = Array(Value).new
        engine = Engine.new(shard_count: manifest.slot_count, default_depth: manifest.default_depth, depth_rules: manifest.rules)
        slots = SlotStore.new(store)
        now = Time.utc
        (0...manifest.slot_count).each_slice(SLOTS) do |ids|
          found = slots.recover(ids.to_set)
          ids.each do |id|
            recovered = found[id]? || raise DamagedError.new("Slot #{id} is damaged")
            slot = load(engine, recovered, id)
            slot.classes = classes
            after : String? = nil
            loop do
              part = slot.inspect_objects(".", after, CHECK_BATCH, examples - problems.size, now)
              checked += part.checked
              refused += part.refused
              failed += part.failed
              problems.concat(part.problems)
              break unless after = part.last
            end
            slot.shard.reset!
          end
        end
        Check.new(checked, refused, failed, problems)
      end

      # What is attached to the objects of a cluster. Yields the plugins that can't be used, and why not.
      def self.load_plugins(store : ObjectStorage, manifest : Cluster::Manifest, & : Objects::Plugin, String ->) : Objects::Classes
        blobs = PluginStore.new(store)
        loaded = Hash(String, Objects::Loaded).new
        manifest.plugins.each do |plugin|
          component = plugin.component || next
          read = ->(hash : String) { blobs.get(manifest.uploads[hash]? || raise PluginStore::MissingError.new("the cluster doesn't know where #{hash} is")) }
          loaded[plugin.digest] = Objects::Loaded.new(plugin, read.call(component), plugin.settings.try(&read))
        rescue ex : ArgumentError | DamagedError | PluginStore::MissingError
          yield plugin, ex.message || "it can't be loaded"
        end
        Objects::Classes.arrange(manifest.plugins, loaded)
      end

      # How many objects are looked for at once.
      CHECK_BATCH = 2_000

      # A slot after all of its writes.
      protected def self.load(engine : Engine, recovered : SlotStore::Recovered, id : Int32) : Cluster::Slot
        dispatcher = Commands::Dispatcher.new(engine.pinned(id), SubscriptionBroker.new, manage_memory: false)
        slot = Cluster::Slot.new(engine.shards[id], dispatcher, Cluster::LogBudget.new, -> { false })
        recovered.state.try { |state| slot.load(state) { |root| engine.owner_roots(root) } }
        slot.log.reset(recovered.seq, recovered.term)
        recovered.entries.each { |entry| slot.repeat(entry) }
        slot
      end

      # The dump of a slot after all of its writes.
      private def replay(engine : Engine, recovered : SlotStore::Recovered, id : Int32) : Value
        slot = Backup.load(engine, recovered, id)
        slot.dump[0].tap { slot.shard.reset! }
      end

      # Puts the ownership roots of some slots into others.
      private class Division
        # A dump of a shard is `[version, clock, tree]`, and a map in that `["map", version, expires_at, idle_ttl_ms,
        # children]` (`NodeCodec`).
        @trees = Hash(Int32, Array(Value)).new
        @version : Int64 = 0_i64
        @clock : Time = Time::UNIX_EPOCH
        # Objects of which only a class may remove what has expired (`Cluster::Slot#dump`).
        @guarded = Set(String).new

        # `former` is how the data is divided so far.
        def initialize(@router : ShardRouter, @former : ShardRouter)
        end

        # `state` is that of a slot.
        def add(state : Value) : Nil
          parts = state.as(Array(Value))
          parts[3]?.try { |patterns| patterns.as(Array(Value)).each { |text| @guarded << text.as(String) } }
          version, clock, tree = parts[0].as(Array(Value))
          @version = Math.max(@version, version.as(Int64))
          @clock = Math.max(@clock, clock.as(Time))
          divide(tree.as(Array(Value)), Array(String).new, [tree.as(Array(Value))])
        end

        # `above` has the maps on the way to `node`, the root first, and `node` itself.
        private def divide(node : Array(Value), path : Array(String), above : Array(Array(Value))) : Nil
          children = node[4].as?(Hash(String, Value)) if node[0] == "map"
          unless children
            raise ArgumentError.new("#{path.join('.')} can't be divided, because it isn't a map. Its shard depth has to be at most #{path.size}")
          end
          # Maps above the ownership roots are only there because of what is in them.
          if children.empty? && !path.empty? && @former.owner_root?(path)
            raise ArgumentError.new("#{path.join('.')} can't be kept, because it is empty. Its shard depth has to be at most #{path.size}")
          end
          children.each do |key, child|
            child = child.as(Array(Value))
            keys = path + [key]
            if @router.owner_root?(keys)
              put(@router.slot_for(keys.join('\0')), keys, above, child)
            else
              divide(child, keys, above + [child])
            end
          end
        end

        private def put(slot : Int32, keys : Array(String), above : Array(Array(Value)), node : Array(Value)) : Nil
          target = @trees[slot] ||= empty_copy(above[0])
          keys.each_with_index do |key, i|
            children = target[4].as(Hash(String, Value))
            if existing = children[key]?.try(&.as(Array(Value)))
              # Several slots had a part of it.
              merge(existing, node) if i == keys.size - 1
              target = existing
            else
              copy = i == keys.size - 1 ? node : empty_copy(above[i + 1])
              children[key] = copy
              target = copy
            end
          end
        end

        private def merge(target : Array(Value), other : Array(Value)) : Nil
          target[1] = Math.max(target[1].as(Int64), other[1].as(Int64))
          into, from = target[4].as?(Hash(String, Value)), other[4].as?(Hash(String, Value))
          return unless target[0] == "map" && other[0] == "map" && into && from
          from.each do |key, child|
            if existing = into[key]?.try(&.as(Array(Value)))
              merge(existing, child.as(Array(Value)))
            else
              into[key] = child
            end
          end
        end

        private def empty_copy(map : Array(Value)) : Array(Value)
          copy = map.dup
          copy[4] = Hash(String, Value).new
          copy
        end

        # Yields the slots that have something, with a state for `Slot#load`. It is like nothing was
        # written before: no client can repeat a write of the former cluster.
        def each(& : Int32, Value ->) : Nil
          @trees.each do |slot, tree|
            state = [[@version, @clock, tree] of Value, Cluster::WriteHistory.new.to_value, Cluster::Lineage.new.to_value] of Value
            state << @guarded.map(&.as(Value)) unless @guarded.empty?
            yield slot, state
          end
        end
      end
    end
  end
end
