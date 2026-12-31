require "tremula/types"
require "tremula/errors"
require "tremula/wire/codec"
require "tremula/version"
require "tremula/cluster/node_info"
require "../storage/envelope"
require "../objects/plugin"

module Tremula
  module Cluster
    # Who holds a slot. Its term increases whenever it gets another primary.
    class Assignment
      property term : Int64
      property primary : String?
      # The replicas that have every write which was confirmed as replicated.
      property in_sync : Array(String)
      # The replicas that are still catching up.
      property learners : Array(String)
      # The learners that keep the latest writes from the start, until they have the rest.
      # Together with the object store, one of these has everything that was confirmed. Only
      # slots without an in-sync replica have any.
      property backups : Array(String)
      # Whether the primary of this term has to load the slot from the object store.
      property? from_storage : Bool
      # The epoch since which no other node confirms writes. What was confirmed before that, or
      # before the primary knew it, may only be in memory.
      property alone_since : Int64
      # Since which epoch each node has had its copy. A node that isn't mentioned drops its copy,
      # and starts with nothing when it gets the slot again. Whoever hears what it had needs to
      # know from which time that is.
      getter held_since : Hash(String, Int64)
      # The epoch since which the backups are the same ones. Before that, others may have confirmed
      # writes.
      property backed_since : Int64

      def initialize(@term = 0_i64, @primary = nil, @in_sync = Array(String).new, @learners = Array(String).new, @from_storage = true, @backups = Array(String).new, @alone_since = 0_i64, @held_since = Hash(String, Int64).new, @backed_since = 0_i64)
      end

      # All nodes that have a copy, the primary first.
      def holders : Array(String)
        primary = @primary
        primary ? [primary] + replicas : replicas
      end

      # Since when a node has had its copy, or 0 if that isn't known.
      def held_since(id : String) : Int64
        @held_since[id]? || 0_i64
      end

      # Notes who has been added in `epoch`, compared to `before`.
      def note_holders(before : Assignment, epoch : Int64) : Nil
        @held_since = holders.to_h { |id| {id, before.holds?(id) ? before.held_since(id) : epoch} }
      end

      # Whether nobody but the primary and the object store confirms writes.
      def alone? : Bool
        @in_sync.empty? && @backups.empty?
      end

      def dup : Assignment
        Assignment.new(@term, @primary, @in_sync.dup, @learners.dup, @from_storage, @backups.dup, @alone_since, @held_since.dup, @backed_since)
      end

      def replicas : Array(String)
        @in_sync + @learners
      end

      def holds?(id : String) : Bool
        @primary == id || @in_sync.includes?(id) || @learners.includes?(id)
      end

      # Makes an in-sync replica the primary, which keeps all confirmed writes.
      def promote(id : String, keep_old : Bool) : Nil
        old = @primary
        @in_sync.delete(id)
        @in_sync << old if keep_old && old
        @primary = id
        @term += 1
        @from_storage = false
      end

      # Has `id`, or whoever is chosen later, load the slot from the object store.
      def reload(id : String?) : Nil
        @primary = id
        @term += 1
        @from_storage = true
        @in_sync.clear
        @learners.clear
        @backups.clear
      end

      def drop_replica(id : String) : Bool
        dropped = !@in_sync.delete(id).nil?
        @backups.delete(id)
        !@learners.delete(id).nil? || dropped
      end
    end

    # A change of the plugins that is being prepared. It only takes effect once all nodes have what they need for it.
    record PluginSwitch,
      id : String,
      # The node that carries it out.
      node : String,
      # All plugins that there are after it.
      plugins : Array(Objects::Plugin),
      # Why nodes can't use them.
      problems : Hash(String, String) = Hash(String, String).new do
      def to_value : Value
        problems = Hash(String, Value).new
        @problems.each { |node, text| problems[node] = text }
        [@id, @node, @plugins.map(&.to_value.as(Value)), problems] of Value
      end

      def self.from_value(value : Value) : PluginSwitch
        id, node, plugins, problems = parts = value.as(Array(Value))
        Storage::Format.limit!("A change of plugins in the cluster manifest", parts.size, 4)
        texts = problems.as(Hash(String, Value)).transform_values(&.as(String))
        new(id.as(String), node.as(String), plugins.as(Array(Value)).map { |plugin| Objects::Plugin.from_value(plugin) }, texts)
      end
    end

    # Components and settings that a node is about to delete, by their names in the object store. Nobody may start to use them.
    record PluginCleanup, node : String, blobs : Array(String) do
      def to_value : Value
        [@node, @blobs.map(&.as(Value))] of Value
      end

      def self.from_value(value : Value) : PluginCleanup
        node, blobs = parts = value.as(Array(Value))
        Storage::Format.limit!("A cleanup in the cluster manifest", parts.size, 2)
        new(node.as(String), blobs.as(Array(Value)).map(&.as(String)))
      end
    end

    record IndexDefinition, name : String, prefix : String, field : String

    # The shared state of a cluster: its nodes, who holds which slot, and the settings all
    # nodes have to agree on. Immutable once published; every change is a new epoch.
    class Manifest
      DEFAULT_FAILOVER_MS = 60_i64

      getter slots : Array(Assignment)
      getter nodes : Hash(String, NodeInfo)
      property epoch : Int64
      # Identifies the attempt that published it.
      property author : String
      # The node that made this change.
      property proposer : String
      property replication_factor : Int32
      getter default_depth : Int32
      getter lease_ttl_ms : Int64
      # How long a node may be silent until others take over from it.
      getter failover_ms : Int64
      # What nodes authenticate to each other with.
      getter secret : String
      getter rules : Hash(String, Int32)
      getter indexes : Array(IndexDefinition)
      # What nodes store and tell each other has to be possible with this format. See `Storage::Format`.
      property format : Int32
      # What decides about objects, and what they can do. In the order in which gates are asked.
      property plugins : Array(Objects::Plugin)
      # What was there before the current version of a plugin, at most one for each.
      property former : Array(Objects::Plugin)
      property pending : PluginSwitch?
      # The digests of the plugins that each node has ready, as far as they are current or pending.
      getter ready : Hash(String, Array(String))
      # The names in the object store of the components and settings that plugins refer to, by their hashes. See `Storage::PluginStore`.
      getter uploads : Hash(String, String)
      property cleanup : PluginCleanup?
      # The name of the only node that there has been, whose options say what the plugins are. Empty if there was none
      # yet, and nil if they are up to commands: once there was another node, or somebody has used one.
      property sole : String?

      def initialize(
        @slots : Array(Assignment),
        @replication_factor : Int32,
        @default_depth : Int32,
        @lease_ttl_ms : Int64,
        @rules : Hash(String, Int32),
        @secret : String = Random::Secure.hex(32),
        @nodes = Hash(String, NodeInfo).new,
        @indexes = Array(IndexDefinition).new,
        @epoch = 0_i64,
        @author = "",
        @failover_ms : Int64 = DEFAULT_FAILOVER_MS,
        @proposer = "",
        @format : Int32 = Storage::Format::CURRENT,
        @plugins = Array(Objects::Plugin).new,
        @former = Array(Objects::Plugin).new,
        @pending : PluginSwitch? = nil,
        @ready = Hash(String, Array(String)).new,
        @cleanup : PluginCleanup? = nil,
        @sole : String? = "",
        @uploads = Hash(String, String).new,
      )
      end

      # The nodes that decide about the next manifest.
      def voters : Array(String)
        @nodes.each_value.reject(&.suspended).map(&.id).to_a.sort!
      end

      # What is attached, and what is about to be.
      def all_plugins : Array(Objects::Plugin)
        pending = @pending
        pending ? @plugins | pending.plugins : @plugins
      end

      # Whether something may want to know who a request is from.
      def asks_who? : Bool
        !@plugins.empty? || !@pending.nil?
      end

      # Whether a node can use all of these plugins.
      def ready?(node : String, plugins : Array(Objects::Plugin) = @plugins) : Bool
        return true if plugins.empty?
        ready = @ready[node]?
        # What is part of Tremula is always there.
        plugins.all? { |plugin| plugin.component.nil? || (ready && ready.includes?(plugin.digest)) }
      end

      # What is attached with this pattern and name, and what was before that.
      def versions(key : {String, String}) : {Objects::Plugin?, Objects::Plugin?}
        {@plugins.find(&.key.==(key)), @former.find(&.key.==(key))}
      end

      # The hashes of the components and settings that nobody may delete.
      def blobs : Set(String)
        (all_plugins + @former).flat_map(&.blobs).to_set
      end

      # Replaces the plugins. The former version of each is kept, so that it can be used again.
      def switch(plugins : Array(Objects::Plugin)) : Nil
        current = @plugins.to_h { |plugin| {plugin.key, plugin} }
        before = @former.to_h { |plugin| {plugin.key, plugin} }
        @former = plugins.compact_map { |plugin| (now = current[plugin.key]?) && now != plugin ? now : before[plugin.key]? }
        @plugins = plugins
      end

      def slot_count : Int32
        @slots.size
      end

      def copy : Manifest
        Manifest.new(
          @slots.map(&.dup), @replication_factor, @default_depth, @lease_ttl_ms, @rules.dup, @secret,
          @nodes.dup, @indexes.dup, @epoch, @author, @failover_ms, @proposer, @format, @plugins.dup, @former.dup, @pending, @ready.dup, @cleanup, @sole, @uploads.dup
        )
      end

      # Has to be called before this manifest replaces `base`.
      def note_changes(base : Manifest) : Nil
        @slots.zip(base.slots) do |slot, before|
          slot.note_holders(before, @epoch)
          slot.backed_since = @epoch unless before.term == slot.term && before.backups == slot.backups
          slot.alone_since = @epoch if slot.alone? && !(before.alone? && before.term == slot.term)
        end
        # A node may let go of what isn't used any more, so it has to say it again if that comes back.
        used = all_plugins.map(&.digest)
        @ready.select! { |id, _| @nodes.has_key?(id) }
        @ready.transform_values!(&.select { |digest| used.includes?(digest) })
        blobs = self.blobs
        @uploads.select! { |hash, _| blobs.includes?(hash) }
      end

      def encode : Bytes
        nodes = Hash(String, Value).new
        @nodes.each { |id, node| nodes[id] = node.to_value }
        rules = Hash(String, Value).new
        @rules.each { |prefix, depth| rules[prefix] = depth.to_i64 }
        map = Hash(String, Value){
          "format"             => @format.to_i64,
          "epoch"              => @epoch,
          "author"             => @author,
          "proposer"           => @proposer,
          "failover_ms"        => @failover_ms,
          "replication_factor" => @replication_factor.to_i64,
          "default_depth"      => @default_depth.to_i64,
          "lease_ttl_ms"       => @lease_ttl_ms,
          "secret"             => @secret,
          "rules"              => rules,
          "indexes"            => @indexes.map { |index| ([index.name, index.prefix, index.field] of Value).as(Value) },
          "nodes"              => nodes,
          "slots"              => @slots.map do |slot|
            ([slot.term, slot.primary, texts(slot.in_sync), texts(slot.learners), slot.from_storage?, texts(slot.backups), slot.alone_since, slot.holders.map { |id| slot.held_since(id).as(Value) }, slot.backed_since] of Value).as(Value)
          end,
        }
        if @format >= Storage::Format::PLUGINS
          map["plugins"] = @plugins.map(&.to_value.as(Value))
          map["former_plugins"] = @former.map(&.to_value.as(Value))
          map["pending"] = @pending.try(&.to_value)
          ready = Hash(String, Value).new
          @ready.each { |id, digests| ready[id] = texts(digests) }
          map["ready"] = ready
          map["cleanup"] = @cleanup.try(&.to_value)
          map["sole"] = @sole
          uploads = Hash(String, Value).new
          @uploads.each { |hash, name| uploads[hash] = name }
          map["uploads"] = uploads
        elsif !@plugins.empty? || @pending
          raise Storage::FormatError.new("Format #{@format} has no place for plugins")
        end
        Wire::Codec.encode_value(map)
      end

      # All that this version knows. Whatever else there may be would be lost with the next change.
      FIELDS = {
        "format", "epoch", "author", "proposer", "failover_ms", "replication_factor", "default_depth", "lease_ttl_ms", "secret", "rules", "indexes",
        "nodes", "slots", "plugins", "former_plugins", "pending", "ready", "cleanup", "sole", "uploads",
      }
      NODE_FIELDS = NodeInfo.new("", "", "", 0).to_value.as(Hash(String, Value)).keys

      private def texts(strings : Array(String)) : Value
        strings.map(&.as(Value))
      end

      def self.decode(bytes : Bytes) : Manifest
        map = Wire::Codec.decode_value(bytes).as(Hash(String, Value))
        Storage::Format.unknown!("The cluster manifest", map.keys.reject { |key| FIELDS.includes?(key) })
        rules = Hash(String, Int32).new
        map["rules"].as(Hash(String, Value)).each { |prefix, depth| rules[prefix] = depth.as(Int64).to_i32 }
        nodes = Hash(String, NodeInfo).new
        map["nodes"].as(Hash(String, Value)).each do |id, node|
          Storage::Format.unknown!("Node #{id} in the cluster manifest", node.as(Hash(String, Value)).keys - NODE_FIELDS)
          nodes[id] = NodeInfo.from_value(id, node)
        end
        new(
          slots: map["slots"].as(Array(Value)).map do |raw|
            term, primary, in_sync, learners, from_storage, backups, alone_since, held_since, backed_since = parts = raw.as(Array(Value))
            Storage::Format.limit!("A slot in the cluster manifest", parts.size, 9)
            assignment = Assignment.new(
              term.as(Int64), primary.as(String?), strings(in_sync), strings(learners), from_storage.as(Bool), strings(backups),
              alone_since.as(Int64), backed_since: backed_since.as(Int64)
            )
            assignment.holders.zip(held_since.as(Array(Value))) { |id, epoch| assignment.held_since[id] = epoch.as(Int64) }
            assignment
          end,
          replication_factor: map["replication_factor"].as(Int64).to_i32,
          default_depth: map["default_depth"].as(Int64).to_i32,
          lease_ttl_ms: map["lease_ttl_ms"].as(Int64),
          rules: rules,
          secret: map["secret"].as(String),
          nodes: nodes,
          indexes: map["indexes"].as(Array(Value)).map do |raw|
            name, prefix, field = parts = strings(raw)
            Storage::Format.limit!("An index in the cluster manifest", parts.size, 3)
            IndexDefinition.new(name, prefix, field)
          end,
          epoch: map["epoch"].as(Int64),
          author: map["author"].as(String),
          failover_ms: map["failover_ms"].as(Int64),
          proposer: map["proposer"].as(String),
          format: map["format"].as(Int64).to_i32,
          plugins: plugins(map["plugins"]?),
          former: plugins(map["former_plugins"]?),
          pending: map["pending"]?.try { |pending| PluginSwitch.from_value(pending) },
          ready: map["ready"]?.as?(Hash(String, Value)).try(&.transform_values { |digests| strings(digests) }) || Hash(String, Array(String)).new,
          cleanup: map["cleanup"]?.try { |cleanup| PluginCleanup.from_value(cleanup) },
          # Format 1 doesn't say, because it has no plugins.
          sole: map.has_key?("sole") ? map["sole"].as(String?) : "",
          uploads: map["uploads"]?.as?(Hash(String, Value)).try(&.transform_values(&.as(String))) || Hash(String, String).new,
        )
      end

      private def self.plugins(value : Value) : Array(Objects::Plugin)
        value.as?(Array(Value)).try(&.map { |plugin| Objects::Plugin.from_value(plugin) }) || Array(Objects::Plugin).new
      end

      private def self.strings(value : Value) : Array(String)
        value.as(Array(Value)).map(&.as(String))
      end
    end
  end
end
