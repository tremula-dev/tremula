require "tremula/cluster/clock"
require "./manifest"
require "../objects/object_class"

module Tremula
  module Cluster
    # How a node takes part in a cluster. The first group of settings is only used by the
    # node that creates the cluster; after that, they are in the manifest.
    class Settings
      property slots : Int32 = 256
      property default_depth : Int32 = 1
      property depth_rules : Hash(String, Int32) = Hash(String, Int32).new
      # How long a node may go on after it last managed to renew its lease in the object store.
      # This matters if no node is left that has a say, and all others have to start over.
      property lease_ttl : Time::Span = 10.seconds
      # How long a node may be silent until others take over from it. A node whose connections
      # are closed is replaced in about half of that time.
      property failover_timeout : Time::Span = Manifest::DEFAULT_FAILOVER_MS.milliseconds

      # Which formats this version can use. Only specs change that, to pretend to be another version.
      property formats : Range(Int32, Int32) = Storage::Format::ALL

      # What the certificate of this node is for, if that isn't the host that others reach it at.
      property tls_name : String? = nil

      # The number of nodes that hold each slot in memory, including the primary. Nil
      # keeps what the cluster uses already, or 2 for a new one.
      property replication_factor : Int32? = nil

      # Writes are copied to the object store at once, but the next upload only starts this long after
      # the previous one. Writes share it if they came up in the meantime.
      property flush_interval : Time::Span = 20.milliseconds
      # How often a slot that has changed gets a new snapshot, which lets go of its log.
      property checkpoint_interval : Time::Span = 5.minutes
      # How often an idle primary contacts its replicas.
      property heartbeat : Time::Span = 250.milliseconds
      # A replica that hasn't replied for this long no longer holds up writes.
      property replica_timeout : Time::Span = 2.seconds
      # How far behind the primary a replica may be and still serve reads.
      property max_staleness : Time::Span = 1.second
      # How long a read waits for a slot to become available. For writes, nodes ask each other again
      # after this time.
      property request_timeout : Time::Span = 5.seconds
      # A write fails if it needs the object store, and that couldn't be reached for this long.
      property store_timeout : Time::Span = 2.seconds
      # A write fails if it can't be confirmed within this time for any other reason, such as a network
      # split that leaves this node without a way to the primary.
      property write_timeout : Time::Span = 15.seconds
      # How often a node looks for a new manifest and considers changes to it.
      property poll_interval : Time::Span = 1.second
      # The memory for writes that are kept for replicas and the object store. If the object store
      # can't keep up, new writes wait.
      property max_log_bytes : Int64 = 256_i64 * 1024 * 1024
      # Where to keep writes until they are in the object store, so that they survive the end of the
      # process. Nil to keep them in memory only. Durable writes don't need this.
      property journal : String? = nil
      # If all nodes that have the latest writes of a slot are down, but have journals: how long the
      # slot waits for one of them, after their leases are over. Normally it doesn't. It goes on with
      # what the object store has, which includes all durable writes, and gets the rest when they are back.
      property recovery_wait : Time::Span = Time::Span.zero
      # Whether they have to survive the end of the machine, too.
      property? journal_sync : Bool = false
      # What writes wait for unless they say something else.
      property write_consistency : String = "durable"
      # What a new cluster attaches to objects, or one that has never had another node than this. For all
      # others, the manifest says that, and what is different here has no effect.
      property classes : Objects::Classes = Objects::Classes::NONE
      # How many instances of each component are made in advance. Every thread can be in a call at the same time.
      property plugin_instances : Int32 = 1
      # How long a change of the plugins waits for nodes that aren't ready for it, before it is cancelled.
      property switch_timeout : Time::Span = 30.seconds

      def initialize
      end

      # What a new cluster uses. As long as nothing else is needed, older versions can use it as well.
      def initial_format : Int32
        (@classes.empty? ? Storage::Format::INITIAL : Storage::Format::PLUGINS).clamp(@formats)
      end

      # Raises unless this node can take part in a cluster that uses `format`.
      def check_format(format : Int32) : Nil
        Storage::Format.check(format, @formats, "The cluster")
        return if @classes.empty? || format >= Storage::Format::PLUGINS
        raise Storage::FormatError.new(
          "Objects and gates (--object-class, --methods-only) need format #{Storage::Format::PLUGINS}, but the cluster uses format #{format}, which older versions know as well. " \
          "Once all nodes have this version, run `upgrade` in `tremula shell`, and then start this node again"
        )
      end
    end
  end
end
