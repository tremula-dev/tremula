require "yaml"
require "./memory_budget"
require "tremula/wire/frame"
require "./cluster/settings"

module Tremula
  # YAML configuration file model (`--config tremula.yml`).
  class Config
    include YAML::Serializable
    include YAML::Serializable::Strict

    property host : String = "127.0.0.1"
    property port : Int32 = 7420
    property admin_host : String = "127.0.0.1"
    property admin_port : Int32? = nil
    property workers : Int32 = System.cpu_count.to_i32
    property max_memory : Int64 = 0_i64
    property eviction : String = "noeviction"
    property max_connections : Int32 = 0
    property idle_timeout_s : Int32? = nil
    # How much each client may do. 0 for no limit.
    property max_requests_per_second : Int32 = 0
    property max_request_bytes : Int32 = Wire::MAX_FRAME_BYTES
    property acls : Array(String) = Array(String).new
    # More of them, one in each line. The file can change while the server runs.
    property acl_file : String? = nil
    # Whether to start without tokens even if other machines can connect.
    property allow_unauthenticated : Bool = false
    property tls_cert : String? = nil
    property tls_key : String? = nil

    # These only matter to the node that creates a cluster.
    property slots : Int32 = 256
    property default_depth : Int32 = 1
    property shard_depths : Hash(String, Int32) = Hash(String, Int32).new
    property lease_ttl_ms : Int64 = 10_000_i64
    property failover_timeout_ms : Int64 = Cluster::Manifest::DEFAULT_FAILOVER_MS

    # The object store. Without one, the server keeps its data to itself and in memory.
    property store : String? = nil
    property node_name : String? = nil
    property advertise_host : String? = nil
    property advertise_port : Int32? = nil
    property advertise_tls_name : String? = nil
    property replication_factor : Int32? = nil
    property write_consistency : String = "durable"
    property flush_interval_ms : Int64 = 20_i64
    property checkpoint_interval_s : Int64 = 300_i64
    property drain_on_shutdown : Bool = false
    # A directory of its own for each node, for writes that aren't in the object store yet. By
    # default, it is named after the port.
    property journal : String? = nil
    property journal_enabled : Bool = true
    property journal_sync : Bool = false
    property recovery_wait_s : Int64 = 0_i64
    property store_timeout_ms : Int64 = 2_000_i64
    property write_timeout_ms : Int64 = 15_000_i64
    # Whether nodes connect to each other with TLS, and the CA that signed their
    # certificates if it isn't one the system knows.
    property peer_tls : Bool = false
    property peer_tls_ca : String? = nil
    # What nodes authenticate with among each other, instead of a secret in the object store.
    property peer_secret_file : String? = nil

    # What objects can do, each as `PATTERN=FILE` with a component. Has to be the same for all nodes.
    property object_classes : Array(String) = Array(String).new
    # JSON Schemas for objects, each as `PATTERN=FILE`.
    property schemas : Array(String) = Array(String).new
    # Patterns of objects that only methods can change.
    property methods_only : Array(String) = Array(String).new
    # Gates that slots no longer ask for although this node doesn't have them, each as `PATTERN=NAME`.
    property dropped_gates : Array(String) = Array(String).new
    # How much each call may do.
    property object_instructions : Int64 = 10_000_000_i64
    property object_time_ms : Int64 = 50_i64
    # Whether each call gets a memory of its own, which makes sure that classes don't keep anything there.
    property object_isolation : Bool = false

    def initialize
    end

    def self.load_file(path : String) : Config
      from_yaml(File.read(path))
    end

    def eviction_policy : EvictionPolicy
      case @eviction.downcase
      when "noeviction"   then EvictionPolicy::NoEviction
      when "allkeys-lru"  then EvictionPolicy::AllKeysLRU
      when "volatile-ttl" then EvictionPolicy::VolatileTTL
      else                     raise ArgumentError.new("Unknown eviction policy: #{@eviction}")
      end
    end

    # Whether clients need a token.
    def tokens? : Bool
      !acls.empty? || !acl_file.nil?
    end

    # Raises if everybody on the network could read and write everything.
    def check_access : Nil
      return if tokens? || allow_unauthenticated || local?
      raise ArgumentError.new("everybody who can reach #{host}:#{port} could read and write everything. Use --acl-file to give out tokens, or --allow-unauthenticated if the network is safe")
    end

    def cluster_settings : Cluster::Settings
      check(max_connections, "max-connections", 0..Int32::MAX)
      check(max_requests_per_second, "max-requests-per-second", 0..100_000_000)
      check(max_request_bytes, "max-request-bytes", 1024..Wire::MAX_FRAME_BYTES)
      check(slots, "slots", 1..65_536)
      check(lease_ttl_ms, "lease-ttl", 500..3_600_000)
      check(failover_timeout_ms, "failover-timeout", 20..60_000)
      check(flush_interval_ms, "flush-interval", 1..3_600_000)
      check(checkpoint_interval_s, "checkpoint-interval", 1..86_400)
      unless write_consistency.in?("eventual", "replicated", "durable")
        raise ArgumentError.new("write-consistency must be eventual, replicated, or durable, not #{write_consistency}")
      end
      replication_factor.try { |factor| check(factor, "replication-factor", 1..16) }

      check(recovery_wait_s, "recovery-wait", 0..86_400)
      check(store_timeout_ms, "store-timeout", 100..3_600_000)
      check(write_timeout_ms, "write-timeout", 100..86_400_000)
      raise ArgumentError.new("peer-secret-file needs a store") if peer_secret_file && !store
      raise ArgumentError.new("journal needs a store") if journal && !store
      raise ArgumentError.new("journal-sync needs a journal") if journal_sync && !(store && journal_enabled)

      {object_classes => "object-class", schemas => "schema", methods_only => "methods-only", dropped_gates => "drop-gate"}.each do |list, name|
        raise ArgumentError.new("#{name} needs a store") unless list.empty? || store
      end
      check(object_instructions, "object-instructions", 1_000..100_000_000_000)
      check(object_time_ms, "object-time", 1..10_000)

      settings = Cluster::Settings.new
      settings.classes = load_classes
      settings.journal = journal || default_journal if journal_enabled
      settings.recovery_wait = recovery_wait_s.seconds
      settings.store_timeout = store_timeout_ms.milliseconds
      settings.write_timeout = write_timeout_ms.milliseconds
      settings.journal_sync = journal_sync
      settings.tls_name = advertise_tls_name
      settings.slots = slots
      settings.default_depth = default_depth
      settings.depth_rules = shard_depths
      settings.lease_ttl = lease_ttl_ms.milliseconds
      settings.failover_timeout = failover_timeout_ms.milliseconds
      settings.replication_factor = replication_factor
      settings.write_consistency = write_consistency
      settings.flush_interval = flush_interval_ms.milliseconds
      settings.checkpoint_interval = checkpoint_interval_s.seconds
      settings
    end

    private def load_classes : Objects::Classes
      limits = Objects::Limits.new(instructions: object_instructions.to_u64, time: object_time_ms.milliseconds, isolated: object_isolation)
      classes = Objects::Classes.new
      # Gates are asked in this order, the fastest first.
      methods_only.each { |pattern| classes.only_methods(Objects::Pattern.new(pattern)) }
      schemas.each { |spec| classes.add_schema(spec, limits) }
      object_classes.each { |spec| classes.add(spec, limits) }
      dropped_gates.each { |spec| classes.drop(spec) }
      classes
    end

    # Whether only programs on this machine can connect.
    def local? : Bool
      host == "localhost" || Socket::IPAddress.parse_v4_fields?(host).try(&.first.==(127)) || host == "::1"
    end

    # A store in memory ends with the process, so there is nothing to come back to.
    private def default_journal : String?
      File.join("tremula-journal", port.to_s) unless store.nil? || store.try(&.starts_with?("mem:"))
    end

    private def check(value : Int, name : String, range : Range) : Nil
      raise ArgumentError.new("#{name} must be from #{range.begin} to #{range.end}, not #{value}") unless range.includes?(value)
    end
  end
end
