require "option_parser"
require "json"
require "./taskhive"

private def json_to_value(any : JSON::Any) : TaskHive::Value
  case raw = any.raw
  when Hash(String, JSON::Any)
    m = Hash(String, TaskHive::Value).new(initial_capacity: raw.size)
    raw.each { |k, v| m[k] = json_to_value(v) }
    m
  when Array(JSON::Any)
    raw.map { |i| json_to_value(i) }
  when String, Int64, Float64, Bool, Nil
    raw
  else
    raw.to_s
  end
end

private def format_value(val : TaskHive::Value, indent : Int32 = 0) : String
  pad = "  " * indent
  case val
  when Nil
    "nil"
  when Hash(String, TaskHive::Value)
    return "{}" if val.empty?
    lines = ["{"]
    val.each do |k, v|
      lines << "#{pad}  #{k}: #{format_value(v, indent + 1)}"
    end
    lines << "#{pad}}"
    lines.join("\n")
  when Array(TaskHive::Value)
    return "[]" if val.empty?
    if val.all? { |x| !x.is_a?(Hash) && !x.is_a?(Array) }
      "[" + val.map { |x| format_value(x) }.join(", ") + "]"
    else
      lines = ["["]
      val.each { |x| lines << "#{pad}  #{format_value(x, indent + 1)}" }
      lines << "#{pad}]"
      lines.join("\n")
    end
  when Bytes
    "bytes(#{val.hexstring})"
  else
    val.inspect
  end
end

private def run_shell(args : Array(String)) : Nil
  host = "127.0.0.1"
  port = TaskHive::Server::DEFAULT_PORT
  token : String? = nil
  use_tls = false

  OptionParser.parse(args) do |parser|
    parser.banner = "Usage: taskhive shell [options]"
    parser.on("-h HOST", "--host=HOST", "Server host (default: 127.0.0.1)") { |v| host = v }
    parser.on("-p PORT", "--port=PORT", "Server port (default: #{TaskHive::Server::DEFAULT_PORT})") { |v| port = v.to_i }
    parser.on("-t TOKEN", "--token=TOKEN", "Authentication token") { |v| token = v }
    parser.on("--tls", "Connect using TLS") { use_tls = true }
    parser.on("--help", "Show help") { puts parser; exit }
  end

  client = TaskHive::Client.new(host, port, tls: use_tls)
  if tok = token
    client.auth(tok)
  end

  puts "Connected to TaskHive #{host}:#{port}. Type 'help' for commands, 'exit' to quit."
  loop do
    print "taskhive> "
    STDOUT.flush
    line = gets
    break unless line
    trimmed = line.strip
    next if trimmed.empty?

    parts = trimmed.split(' ', 3)
    cmd = parts[0].downcase

    begin
      case cmd
      when "exit", "quit"
        break
      when "help"
        puts "Commands: get <path> | set <path> <json_or_str> | del <path> | incr <path> [delta] | ls [path] | info | metrics | top | cluster | follow <path> | watch <path> | exit"
      when "get"
        puts format_value(client.get(parts[1]))
      when "set"
        raw = parts[2]? || ""
        val : TaskHive::Value = begin
          json_to_value(JSON.parse(raw))
        rescue
          raw
        end
        puts client.set(parts[1], val)
      when "del"
        puts client.del(parts[1])
      when "incr"
        delta = parts[2]?.try(&.to_i64?) || 1_i64
        puts client.incr(parts[1], delta)
      when "ls", "children"
        puts format_value(client.children(parts[1]? || ".").map(&.as(TaskHive::Value)))
      when "info"
        puts format_value(client.info)
      when "metrics"
        puts format_value(client.metrics)
      when "top"
        puts format_value(client.memory_top)
      when "cluster"
        puts format_value(client.cluster_topology)
      when "follow"
        sub = client.stream_follow(parts[1], after: parts[2]? || "0-0")
        puts "Following #{parts[1]} (Ctrl+C to stop)..."
        loop { puts format_value(sub.receive) }
      when "watch"
        sub = client.watch(parts[1]? || ".")
        puts "Watching #{parts[1]? || "."} (Ctrl+C to stop)..."
        loop { puts format_value(sub.receive) }
      else
        puts "Unknown command: #{cmd} (try 'help')"
      end
    rescue ex
      puts "ERROR: #{ex.message}"
    end
  end
  client.close
end

if ARGV.first? == "shell"
  run_shell(ARGV[1..])
  exit
end

# Reports mistakes in the configuration without a stack trace.
private def configure(&)
  yield
rescue ex : ArgumentError | OptionParser::Exception | YAML::ParseException | File::Error | OpenSSL::Error | ObjectStore::Error | Socket::Error | TaskHive::Error
  abort "taskhive: #{ex.message}"
end

# Pre-scan for --config FILE so CLI flags override YAML defaults
config = TaskHive::Config.new
ARGV.each_with_index do |arg, idx|
  if arg.starts_with?("--config=")
    config = configure { TaskHive::Config.load_file(arg.split("=", 2)[1]) }
  elsif arg == "--config" || arg == "-c"
    if file = ARGV[idx + 1]?
      config = configure { TaskHive::Config.load_file(file) }
    end
  end
end

configure do
  OptionParser.parse(ARGV) do |parser|
    parser.banner = "Usage: taskhive [shell | options]"

    parser.on("-c FILE", "--config=FILE", "Load YAML configuration file") { |_| }
    parser.on("-h HOST", "--host=HOST", "Bind address (default: #{config.host})") { |v| config.host = v }
    parser.on("-p PORT", "--port=PORT", "Listen port (default: #{config.port})") { |v| config.port = v.to_i }
    parser.on("--admin-host=HOST", "Admin HTTP bind address (default: #{config.admin_host})") { |v| config.admin_host = v }
    parser.on("--admin-port=PORT", "Enable HTTP admin server (/healthz, /readyz, /metrics)") { |v| config.admin_port = v.to_i }
    parser.on("-w N", "--workers=N", "Parallel worker threads under -Dexecution_context (default: #{config.workers})") { |v| config.workers = v.to_i }
    parser.on("--slots=N", "Number of slots that the data is divided into. Fixed once a cluster exists (default: #{config.slots})") { |v| config.slots = v.to_i }
    parser.on("--default-depth=N", "Default namespace shard depth (default: #{config.default_depth})") { |v| config.default_depth = v.to_i }
    parser.on("--shard-depth=RULE", "Namespace shard depth rule, e.g. sessions=2 (repeatable)") do |v|
      parts = v.split("=", 2)
      raise ArgumentError.new("Invalid --shard-depth format (expected PREFIX=DEPTH): #{v}") unless parts.size == 2
      config.shard_depths[parts[0]] = parts[1].to_i
    end
    parser.on("--max-memory=BYTES", "Max memory budget in bytes (0 = unlimited)") { |v| config.max_memory = v.to_i64 }
    parser.on("--eviction=POLICY", "Eviction policy: noeviction | allkeys-lru | volatile-ttl") { |v| config.eviction = v }
    parser.on("--max-connections=N", "Max concurrent client connections (0 = unlimited)") { |v| config.max_connections = v.to_i }
    parser.on("--idle-timeout=SECS", "Disconnect idle clients after N seconds") { |v| config.idle_timeout_s = v.to_i }
    parser.on("--store=URI", "Object store of the cluster: file:///dir, s3://bucket/prefix, gs://..., az://...") { |v| config.store = v }
    parser.on("--node-name=NAME", "Name of this node (default: its address)") { |v| config.node_name = v }
    parser.on("--advertise-host=HOST", "Host that other nodes and clients reach this node at") { |v| config.advertise_host = v }
    parser.on("--advertise-port=PORT", "Port that other nodes and clients reach this node at") { |v| config.advertise_port = v.to_i }
    parser.on("--replication-factor=N", "Nodes that hold each slot in memory, including the primary (default: 2)") { |v| config.replication_factor = v.to_i }
    parser.on("--write-consistency=LEVEL", "What writes wait for by default: eventual | replicated | durable (default: #{config.write_consistency})") { |v| config.write_consistency = v }
    parser.on("--flush-interval=MS", "Least time between two uploads to the object store. Writes that come up in the meantime share the next one (default: #{config.flush_interval_ms})") { |v| config.flush_interval_ms = v.to_i64 }
    parser.on("--checkpoint-interval=SECS", "How often changed slots are saved as a whole (default: #{config.checkpoint_interval_s})") { |v| config.checkpoint_interval_s = v.to_i64 }
    parser.on("--journal=DIR", "Local directory of this node for writes that aren't in the object store yet, so that they survive if all nodes crash (default with --store: taskhive-journal/PORT)") do |v|
      config.journal = v
      config.journal_enabled = true
    end
    parser.on("--no-journal", "Keep these writes in memory only") do
      config.journal = nil
      config.journal_enabled = false
    end
    parser.on("--journal-sync", "Wait for the disk, so that they also survive a power failure") { config.journal_sync = true }
    parser.on("--store-timeout=MS", "Writes that need the object store fail once it couldn't be reached for this long (default: #{config.store_timeout_ms})") { |v| config.store_timeout_ms = v.to_i64 }
    parser.on("--write-timeout=MS", "Writes that can't be confirmed for any other reason fail after this time (default: #{config.write_timeout_ms})") { |v| config.write_timeout_ms = v.to_i64 }
    parser.on("--recovery-wait=SECS", "How long slots wait for a node with their latest writes in its journal, if all that have them are down (default: #{config.recovery_wait_s})") { |v| config.recovery_wait_s = v.to_i64 }
    parser.on("--lease-ttl=MS", "How long a node goes on without the object store. Fixed once a cluster exists (default: #{config.lease_ttl_ms})") { |v| config.lease_ttl_ms = v.to_i64 }
    parser.on("--failover-timeout=MS", "How long a node may be silent until others take over from it. Fixed once a cluster exists (default: #{config.failover_timeout_ms})") { |v| config.failover_timeout_ms = v.to_i64 }
    parser.on("--drain-on-shutdown", "On SIGTERM, first copy all slots to other nodes") { config.drain_on_shutdown = true }
    parser.on("--peer-tls", "Connect to other nodes with TLS") { config.peer_tls = true }
    parser.on("--peer-tls-ca=FILE", "CA certificate that the certificates of other nodes are signed with") do |v|
      config.peer_tls = true
      config.peer_tls_ca = v
    end
    parser.on("--acl=SPEC", "Prefix ACL token: TOKEN:NAME:PREFIX=rwsa,... (repeatable)") { |v| config.acls << v }
    parser.on("--allow-unauthenticated", "Start without --acl even if other machines can connect") { config.allow_unauthenticated = true }
    parser.on("--tls-cert=FILE", "TLS certificate PEM file") { |v| config.tls_cert = v }
    parser.on("--tls-key=FILE", "TLS private key PEM file") { |v| config.tls_key = v }
    parser.on("-v", "--version", "Show version") do
      puts "TaskHive v#{TaskHive::VERSION}"
      exit
    end
    parser.on("--help", "Show help") do
      puts parser
      exit
    end
  end
end

server, admin_http = configure do
  auth = TaskHive::Security::AuthManager.new
  config.acls.each { |spec| auth.add_rule_spec(spec) }

  config.check_access
  if config.acls.empty? && !config.local?
    Log.warn { "Everybody who can reach #{config.host}:#{config.port} can read and write everything. Use --acl to change that" }
  end

  tls_context : OpenSSL::SSL::Context::Server? = nil
  if cert = config.tls_cert
    raise ArgumentError.new("Both --tls-cert and --tls-key are required for TLS") unless config.tls_key
    ctx = OpenSSL::SSL::Context::Server.new
    ctx.certificate_chain = cert
    ctx.private_key = config.tls_key.not_nil!
    tls_context = ctx
  end

  peer_tls : Bool | OpenSSL::SSL::Context::Client = config.peer_tls
  if ca = config.peer_tls_ca
    peer_context = OpenSSL::SSL::Context::Client.new
    peer_context.ca_certificates = ca
    peer_tls = peer_context
  end

  settings = config.cluster_settings
  storage = config.store.try { |uri| TaskHive::Storage::ObjectStorage.open(uri) }
  slots = config.slots
  default_depth = config.default_depth
  if storage
    # An existing cluster decides this.
    manifest = TaskHive::Cluster::Control.open(storage, settings).manifest
    slots = manifest.slot_count
    default_depth = manifest.default_depth
  end

  engine = TaskHive::Engine.new(
    shard_count: slots,
    default_depth: default_depth,
    depth_rules: config.shard_depths,
    max_memory_bytes: config.max_memory,
    eviction_policy: config.eviction_policy,
  )

  server = TaskHive::Server.new(
    host: config.host,
    port: config.port,
    engine: engine,
    storage: storage,
    settings: settings,
    node_name: config.node_name,
    advertise_host: config.advertise_host,
    advertise_port: config.advertise_port,
    auth: auth,
    tls_context: tls_context,
    workers: config.workers,
    peer_tls: peer_tls,
    max_connections: config.max_connections,
    idle_timeout: config.idle_timeout_s.try(&.seconds)
  )

  admin = config.admin_port.try { |port| TaskHive::AdminHttpServer.new(server, host: config.admin_host, port: port) }
  {server, admin}
end

if admin = admin_http
  spawn admin.start
end

stopped = Channel(Nil).new
stopping = Atomic(Bool).new(false)
Process.on_terminate do
  next if stopping.swap(true)
  spawn do
    if config.drain_on_shutdown && (cluster = server.cluster)
      begin
        cluster.drain
        until cluster.drained?
          sleep 100.milliseconds
        end
      rescue ex : TaskHive::ClientError
        # This is the only node. Its slots stay in the object store.
        Log.warn { ex.message }
      end
    end
    admin_http.try &.close
    server.close
    stopped.close
  end
end

begin
  server.start
rescue ex : TaskHive::Error
  # It may have been stopped before it had joined the cluster.
  raise ex unless stopping.get
end
# The accept loop ends before the server has left the cluster.
stopped.receive? if stopping.get
