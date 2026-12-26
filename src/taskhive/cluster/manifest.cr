require "../types"
require "../errors"
require "../wire/codec"
require "../storage/envelope"
require "../version"

module TaskHive
  module Cluster
    # One run of a node. The id has a random suffix, so that a node that restarts, and
    # has lost what it had in memory, is a different one.
    #
    # A `suspended` node didn't respond. Others have taken over from it, and it has no say
    # in changes to the manifest until it is back. `since` is the epoch that did that.
    #
    # With a `journal`, it still has its latest writes after a crash.
    #
    # `version` is that of its program, and `formats` are those that it can use (`Storage::Format`).
    #
    # `tls_name` is what its certificate is for, if that isn't its host.
    record NodeInfo, id : String, name : String, host : String, port : Int32, leaving : Bool = false, suspended : Bool = false, since : Int64 = 0_i64, journal : Bool = false, version : String = VERSION, formats : Range(Int32, Int32) = Storage::Format::ALL, tls_name : String? = nil do
      def self.new_id(name : String) : String
        "#{name}~#{Random::Secure.hex(4)}"
      end

      def to_value : Value
        Hash(String, Value){"name" => @name, "host" => @host, "port" => @port.to_i64, "leaving" => @leaving, "suspended" => @suspended, "since" => @since, "journal" => @journal, "version" => @version, "formats" => [@formats.begin.to_i64, @formats.end.to_i64] of Value, "tls_name" => @tls_name}
      end

      def self.from_value(id : String, value : Value) : NodeInfo
        map = value.as(Hash(String, Value))
        oldest, newest = map["formats"].as(Array(Value)).map(&.as(Int64).to_i32)
        new(
          id, map["name"].as(String), map["host"].as(String), map["port"].as(Int64).to_i32, map["leaving"].as(Bool), map["suspended"].as(Bool),
          map["since"].as(Int64), map["journal"].as(Bool), map["version"].as(String), oldest..newest, map["tls_name"].as(String?)
        )
      end
    end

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
      )
      end

      # The nodes that decide about the next manifest.
      def voters : Array(String)
        @nodes.each_value.reject(&.suspended).map(&.id).to_a.sort!
      end

      def slot_count : Int32
        @slots.size
      end

      def copy : Manifest
        Manifest.new(
          @slots.map(&.dup), @replication_factor, @default_depth, @lease_ttl_ms, @rules.dup, @secret,
          @nodes.dup, @indexes.dup, @epoch, @author, @failover_ms, @proposer, @format
        )
      end

      # Has to be called before this manifest replaces `base`.
      def note_changes(base : Manifest) : Nil
        @slots.zip(base.slots) do |slot, before|
          slot.note_holders(before, @epoch)
          slot.backed_since = @epoch unless before.term == slot.term && before.backups == slot.backups
          slot.alone_since = @epoch if slot.alone? && !(before.alone? && before.term == slot.term)
        end
      end

      def encode : Bytes
        nodes = Hash(String, Value).new
        @nodes.each { |id, node| nodes[id] = node.to_value }
        rules = Hash(String, Value).new
        @rules.each { |prefix, depth| rules[prefix] = depth.to_i64 }
        Wire::Codec.encode_value(Hash(String, Value){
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
        })
      end

      private def texts(strings : Array(String)) : Value
        strings.map(&.as(Value))
      end

      def self.decode(bytes : Bytes) : Manifest
        map = Wire::Codec.decode_value(bytes).as(Hash(String, Value))
        rules = Hash(String, Int32).new
        map["rules"].as(Hash(String, Value)).each { |prefix, depth| rules[prefix] = depth.as(Int64).to_i32 }
        nodes = Hash(String, NodeInfo).new
        map["nodes"].as(Hash(String, Value)).each { |id, node| nodes[id] = NodeInfo.from_value(id, node) }
        new(
          slots: map["slots"].as(Array(Value)).map do |raw|
            term, primary, in_sync, learners, from_storage, backups, alone_since, held_since, backed_since = raw.as(Array(Value))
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
            name, prefix, field = strings(raw)
            IndexDefinition.new(name, prefix, field)
          end,
          epoch: map["epoch"].as(Int64),
          author: map["author"].as(String),
          failover_ms: map["failover_ms"].as(Int64),
          proposer: map["proposer"].as(String),
          format: map["format"].as(Int64).to_i32,
        )
      end

      private def self.strings(value : Value) : Array(String)
        value.as(Array(Value)).map(&.as(String))
      end
    end
  end
end
