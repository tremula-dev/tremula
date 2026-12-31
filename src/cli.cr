require "option_parser"
require "json"
require "./tremula-server"
require "./tremula/backup_command"

private def json_to_value(any : JSON::Any) : Tremula::Value
  case raw = any.raw
  when Hash(String, JSON::Any)
    m = Hash(String, Tremula::Value).new(initial_capacity: raw.size)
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

private def format_value(val : Tremula::Value, indent : Int32 = 0) : String
  pad = "  " * indent
  case val
  when Nil
    "nil"
  when Hash(String, Tremula::Value)
    return "{}" if val.empty?
    lines = ["{"]
    val.each do |k, v|
      lines << "#{pad}  #{k}: #{format_value(v, indent + 1)}"
    end
    lines << "#{pad}}"
    lines.join("\n")
  when Array(Tremula::Value)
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
  port = Tremula::Server::DEFAULT_PORT
  token = ENV["TREMULA_TOKEN"]?
  use_tls = false
  ca : String? = nil
  commands = Array(String).new

  OptionParser.parse(args) do |parser|
    parser.banner = "Usage: tremula shell [options]"
    parser.on("-h HOST", "--host=HOST", "Server host (default: 127.0.0.1)") { |v| host = v }
    parser.on("-p PORT", "--port=PORT", "Server port (default: #{Tremula::Server::DEFAULT_PORT})") { |v| port = v.to_i }
    parser.on("-t TOKEN", "--token=TOKEN", "Authentication token. Other users of the machine can see it, so better set TREMULA_TOKEN") { |v| token = v }
    parser.on("-e COMMAND", "--execute=COMMAND", "Run a command and exit, with status 1 if it fails (repeatable)") { |v| commands << v }
    parser.on("--tls", "Connect using TLS") { use_tls = true }
    parser.on("--tls-ca=FILE", "CA certificate that the certificate of the server is signed with") { |v| ca = v }
    parser.on("--help", "Show help") { puts parser; exit }
  end

  tls : Bool | OpenSSL::SSL::Context::Client = use_tls
  if file = ca
    tls = OpenSSL::SSL::Context::Client.new
    tls.ca_certificates = file
  end
  client = Tremula::Client.new(host, port, tls: tls)
  if tok = token
    client.auth(tok)
  end

  unless commands.empty?
    worked = commands.all? { |line| run_command(client, line) }
    client.close
    exit worked ? 0 : 1
  end

  puts "Connected to Tremula #{host}:#{port}. Type 'help' for commands, 'exit' to quit."
  loop do
    print "tremula> "
    STDOUT.flush
    line = gets.try(&.strip) || break
    next if line.empty?
    break if line.downcase.in?("exit", "quit")
    run_command(client, line)
  end
  client.close
end

# Tokenizes a shell command line while preserving:
# - single- and double-quoted arguments (stripping outer quotes),
# - bracketed/parenthesized/braced expressions containing spaces (e.g. `cart[?(@.qty > 1)].sku` or raw JSON `{...}`).
private def tokenize_shell(line : String) : Array(String)
  tokens = Array(String).new
  buf = IO::Memory.new
  in_token = false
  quote : Char? = nil
  bracket_depth = 0
  paren_depth = 0
  brace_depth = 0
  escaped = false

  line.each_char do |ch|
    if escaped
      buf << ch
      escaped = false
      in_token = true
      next
    end

    if q = quote
      if ch == '\\' && q == '"'
        escaped = true
      elsif ch == q
        quote = nil
      else
        buf << ch
      end
      next
    end

    inside_expr = bracket_depth > 0 || paren_depth > 0 || brace_depth > 0
    if ch.ascii_whitespace? && !inside_expr
      if in_token
        tokens << buf.to_s
        buf.clear
        in_token = false
      end
      next
    end

    if (ch == '\'' || ch == '"') && !in_token
      quote = ch
      in_token = true
      next
    end

    case ch
    when '[' then bracket_depth += 1
    when ']' then bracket_depth -= 1 if bracket_depth > 0
    when '(' then paren_depth += 1
    when ')' then paren_depth -= 1 if paren_depth > 0
    when '{' then brace_depth += 1
    when '}' then brace_depth -= 1 if brace_depth > 0
    end
    buf << ch
    in_token = true
  end

  tokens << buf.to_s if in_token
  tokens
end

# Returns whether it worked.
private def run_command(client : Tremula::Client, line : String) : Bool
  parts = tokenize_shell(line.strip)
  return true if parts.empty?
  command = parts[0].downcase
  path = -> { parts[1]? || raise ArgumentError.new("#{command} needs a path") }
  case command
  when "help"
    puts "Commands: ping | get <path> | set <path> <json_or_str> | del <path> | exists <path> | type <path> | incr <path> [delta] | call <object>.<method> [json] | expire <path> <ttl_ms> [idle] | pttl <path> | ls [path] | info | metrics | top | gates [path] | plugin ... | cluster | drain [node] | upgrade | save [all] | follow <path> | watch <path> | exit"
  when "ping"
    puts client.ping
  when "get"
    puts format_value(client.get(path.call))
  when "set"
    raw = parts.size > 3 ? parts[2..].join(" ") : (parts[2]? || "")
    val : Tremula::Value = begin
      json_to_value(JSON.parse(raw))
    rescue
      raw
    end
    puts client.set(path.call, val)
  when "del"
    puts client.del(path.call)
  when "exists"
    puts client.exists?(path.call)
  when "type"
    puts client.type(path.call)
  when "incr"
    delta = parts[2]?.try(&.to_i64?) || 1_i64
    puts client.incr(path.call, delta)
  when "call"
    arguments = parts.size > 2 ? json_to_value(JSON.parse(parts[2..].join(" "))) : nil
    puts format_value(client.call_method(path.call, arguments))
  when "expire"
    ms = parts[2]?.try(&.to_i64?) || raise ArgumentError.new("expire needs <path> <ttl_ms> [idle]")
    if parts[3]?.try(&.downcase) == "idle"
      puts client.expire(path.call, idle_ttl_ms: ms)
    else
      puts client.expire(path.call, ttl_ms: ms)
    end
  when "pttl"
    puts client.pttl(path.call)
  when "ls", "children"
    puts format_value(client.children(parts[1]? || ".").map(&.as(Tremula::Value)))
  when "info"
    puts format_value(client.info)
  when "metrics"
    puts format_value(client.metrics)
  when "top"
    puts format_value(client.memory_top)
  when "gates"
    puts format_value(client.gate_check(parts[1]? || "."))
  when "plugin"
    run_plugin_command(client, parts[1..])
  when "cluster"
    puts format_value(client.cluster_topology)
  when "drain"
    puts format_value(client.cluster_drain(parts[1]?))
  when "upgrade"
    puts format_value(client.cluster_upgrade)
  when "save"
    puts client.save(all: parts[1]? == "all")
  when "follow"
    sub = client.stream_follow(path.call, after: parts[2]? || "0-0")
    puts "Following #{path.call} (Ctrl+C to stop)..."
    loop { puts format_value(sub.receive) }
  when "watch"
    sub = client.watch(parts[1]? || ".")
    puts "Watching #{parts[1]? || "."} (Ctrl+C to stop)..."
    loop { puts format_value(sub.receive) }
  else
    raise ArgumentError.new("Unknown command: #{command} (try 'help')")
  end
  true
rescue ex
  STDERR.puts "ERROR: #{ex.message}"
  false
end

PLUGIN_USAGE = <<-TEXT
  plugin list                       what is attached to objects, and what is stored
  plugin put FILE                   upload a component or settings, and show the hash
  plugin attach PATTERN NAME [COMPONENT] [settings=...] [mode=report|enforce] [instructions=N] [isolated=true] [force]
                                    COMPONENT and settings are files or hashes. What isn't given stays as it is,
                                    and settings= removes them
  plugin rollback PATTERN NAME [force]
  plugin detach PATTERN NAME
  plugin prune                      delete what isn't attached, and wasn't before the last change
  TEXT

private def run_plugin_command(client : Tremula::Client, words : Array(String)) : Nil
  # What isn't a hash is a file.
  upload = ->(text : String) { text.matches?(/\A[0-9a-f]{64}\z/) ? text : client.plugin_put(File.read(text).to_slice) }
  command, pattern, name = words[0]?, words[1]?, words[2]?
  if command == "attach" && pattern && name
    component = settings = report = instructions = isolated = nil
    force = false
    words.skip(3).each do |word|
      key, separator, value = word.partition('=')
      case key
      when "force"        then force = value.in?("", "true")
      when "settings"     then settings = value.empty? ? "" : upload.call(value)
      when "instructions" then instructions = value.to_i64
      when "isolated"     then isolated = value == "true"
      when "mode"
        raise ArgumentError.new("mode must be enforce or report") unless value.in?("enforce", "report")
        report = value == "report"
      else
        raise ArgumentError.new("Unknown option #{word}. Usage:\n#{PLUGIN_USAGE}") if component || !separator.empty?
        component = upload.call(word)
      end
    end
    puts format_value(client.plugin_attach(pattern, name, component, settings, report, instructions, isolated, force))
  elsif command == "rollback" && pattern && name
    puts format_value(client.plugin_roll_back(pattern, name, force: words[3]? == "force"))
  elsif command == "detach" && pattern && name
    puts format_value(client.plugin_detach(pattern, name))
  elsif command == "put" && pattern
    puts client.plugin_put(File.read(pattern).to_slice)
  elsif command == "prune"
    puts format_value(client.plugin_prune.map(&.as(Tremula::Value)))
  elsif command == "list"
    puts format_value(client.plugin_list)
  else
    raise ArgumentError.new("Usage:\n#{PLUGIN_USAGE}")
  end
end

# Reports mistakes in the configuration without a stack trace.
private def configure(&)
  yield
rescue ex : ArgumentError | IO::Error | OptionParser::Exception | YAML::ParseException | OpenSSL::Error | ObjectStore::Error | Socket::Error | Tremula::Error
  abort "tremula: #{ex.message}"
end

if ARGV.first? == "shell"
  configure { run_shell(ARGV[1..]) }
  exit
end

if (command = ARGV.first?) && command.in?("backup", "restore")
  exit configure { Tremula::BackupCommand.run(command, ARGV[1..]) }
end

# Pre-scan for --config FILE so CLI flags override YAML defaults
config = Tremula::Config.new
ARGV.each_with_index do |arg, idx|
  if arg.starts_with?("--config=")
    config = configure { Tremula::Config.load_file(arg.split("=", 2)[1]) }
  elsif arg == "--config" || arg == "-c"
    if file = ARGV[idx + 1]?
      config = configure { Tremula::Config.load_file(file) }
    end
  end
end

# For containers, which have to listen on all interfaces.
ENV["TREMULA_HOST"]?.try { |host| config.host = host }

configure do
  OptionParser.parse(ARGV) do |parser|
    parser.banner = "Usage: tremula [options]\n       tremula shell | backup | restore [options]"

    parser.on("-c FILE", "--config=FILE", "Load YAML configuration file") { |_| }
    parser.on("-h HOST", "--host=HOST", "Bind address (default: #{config.host})") { |v| config.host = v }
    parser.on("-p PORT", "--port=PORT", "Listen port (default: #{config.port})") { |v| config.port = v.to_i }
    parser.on("--admin-host=HOST", "Admin HTTP bind address (default: #{config.admin_host})") { |v| config.admin_host = v }
    parser.on("--admin-port=PORT", "Enable HTTP admin server (/healthz, /readyz, /metrics)") { |v| config.admin_port = v.to_i }
    parser.on("-w N", "--workers=N", "Parallel worker threads under -Dexecution_context (default: #{config.workers})") { |v| config.workers = v.to_i }
    parser.on("--slots=N", "Number of slots that the data is divided into. Only tremula restore can change it afterwards (default: #{config.slots})") { |v| config.slots = v.to_i }
    parser.on("--default-depth=N", "Default namespace shard depth (default: #{config.default_depth})") { |v| config.default_depth = v.to_i }
    parser.on("--shard-depth=RULE", "Namespace shard depth rule, e.g. sessions=2 (repeatable)") do |v|
      parts = v.split("=", 2)
      raise ArgumentError.new("Invalid --shard-depth format (expected PREFIX=DEPTH): #{v}") unless parts.size == 2
      config.shard_depths[parts[0]] = parts[1].to_i
    end
    parser.on("--max-memory=BYTES", "Memory for data, in bytes. The process can take three to four times as much under load (0 = unlimited)") { |v| config.max_memory = v.to_i64 }
    parser.on("--eviction=POLICY", "Eviction policy: noeviction | allkeys-lru | volatile-ttl") { |v| config.eviction = v }
    parser.on("--max-connections=N", "Max concurrent client connections (0 = unlimited)") { |v| config.max_connections = v.to_i }
    parser.on("--max-requests-per-second=N", "Let each client wait that makes more requests than this. A client is a token, or an address without --acl-file (0 = unlimited)") { |v| config.max_requests_per_second = v.to_i }
    parser.on("--max-request-bytes=N", "Reject larger requests (default: #{config.max_request_bytes})") { |v| config.max_request_bytes = v.to_i }
    parser.on("--idle-timeout=SECS", "Disconnect idle clients after N seconds") { |v| config.idle_timeout_s = v.to_i }
    parser.on("--store=URI", "Object store of the cluster: file:///dir, s3://bucket/prefix, gs://..., az://...") { |v| config.store = v }
    parser.on("--node-name=NAME", "Name of this node (default: its address)") { |v| config.node_name = v }
    parser.on("--advertise-host=HOST", "Host that other nodes and clients reach this node at") { |v| config.advertise_host = v }
    parser.on("--advertise-tls-name=NAME", "Name in the certificate of this node, if that isn't --advertise-host") { |v| config.advertise_tls_name = v }
    parser.on("--advertise-port=PORT", "Port that other nodes and clients reach this node at") { |v| config.advertise_port = v.to_i }
    parser.on("--replication-factor=N", "Nodes that hold each slot in memory, including the primary (default: 2)") { |v| config.replication_factor = v.to_i }
    parser.on("--write-consistency=LEVEL", "What writes wait for by default: eventual | replicated | durable (default: #{config.write_consistency})") { |v| config.write_consistency = v }
    parser.on("--flush-interval=MS", "Least time between two uploads to the object store. Writes that come up in the meantime share the next one (default: #{config.flush_interval_ms})") { |v| config.flush_interval_ms = v.to_i64 }
    parser.on("--checkpoint-interval=SECS", "How often changed slots are saved as a whole (default: #{config.checkpoint_interval_s})") { |v| config.checkpoint_interval_s = v.to_i64 }
    parser.on("--journal=DIR", "Local directory of this node for writes that aren't in the object store yet, so that they survive if all nodes crash (default with --store: tremula-journal/PORT)") do |v|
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
    parser.on("--peer-secret-file=FILE", "What nodes authenticate with, instead of a secret in the object store. The first line is used, and all are accepted") { |v| config.peer_secret_file = v }
    parser.on("--object-class=SPEC", "What a new cluster attaches to objects: a component with methods, or that validates changes or decides about access. PATTERN=FILE, e.g. sales.*=flash_sale.wasm, optionally followed by ,settings=FILE ,mode=report ,name=NAME (repeatable). Once there has been another node, only `plugin` in tremula shell changes it") { |v| config.object_classes << v }
    parser.on("--methods-only=PATTERN", "The same for objects that only their methods can change (repeatable)") { |v| config.methods_only << v }
    parser.on("--object-instructions=N", "Instructions that a call of these components may take (default: #{config.object_instructions})") { |v| config.object_instructions = v.to_i64 }
    parser.on("--object-isolation", "Give each of these calls a memory of its own, which is a lot slower") { config.object_isolation = true }
    parser.on("--acl-file=FILE", "File with a token in each line: TOKEN:NAME:PREFIX=rwcsa,... or sha256:HASH:NAME:PREFIX=rwcsa,...") { |v| config.acl_file = v }
    parser.on("--acl=SPEC", "The same for one token (repeatable). Other users of the machine can see it, so better use a file") { |v| config.acls << v }
    parser.on("--allow-unauthenticated", "Start without tokens even if other machines can connect") { config.allow_unauthenticated = true }
    parser.on("--tls-cert=FILE", "TLS certificate PEM file") { |v| config.tls_cert = v }
    parser.on("--tls-key=FILE", "TLS private key PEM file") { |v| config.tls_key = v }
    parser.on("-v", "--version", "Show version") do
      puts "Tremula v#{Tremula::VERSION}"
      exit
    end
    parser.on("--help", "Show help") do
      puts parser
      exit
    end
  end
end

server, admin_http = configure do
  settings = config.cluster_settings
  config.check_access
  secrets = Tremula::Secrets.new(config)
  if !config.tokens? && !config.local?
    Log.warn { "Everybody who can reach #{config.host}:#{config.port} can read and write everything. Use --acl-file to change that" }
  end

  storage = config.store.try { |uri| Tremula::Storage::ObjectStorage.open(uri) }
  slots = config.slots
  default_depth = config.default_depth
  if storage
    # An existing cluster decides this.
    manifest = Tremula::Cluster::Control.open(storage, settings).manifest
    slots = manifest.slot_count
    default_depth = manifest.default_depth
  end

  engine = Tremula::Engine.new(
    shard_count: slots,
    default_depth: default_depth,
    depth_rules: config.shard_depths,
    max_memory_bytes: config.max_memory,
    eviction_policy: config.eviction_policy,
  )

  server = Tremula::Server.new(
    host: config.host,
    port: config.port,
    engine: engine,
    storage: storage,
    settings: settings,
    node_name: config.node_name,
    advertise_host: config.advertise_host,
    advertise_port: config.advertise_port,
    auth: secrets.auth,
    tls_context: secrets.tls_context,
    workers: config.workers,
    peer_tls: secrets.peer_tls,
    peer_secrets: secrets.peer_secrets,
    max_requests_per_second: config.max_requests_per_second,
    max_request_bytes: config.max_request_bytes,
    max_connections: config.max_connections,
    idle_timeout: config.idle_timeout_s.try(&.seconds)
  )

  server.secrets = secrets
  secrets.watch(server)

  admin = config.admin_port.try { |port| Tremula::AdminHttpServer.new(server, host: config.admin_host, port: port) }
  {server, admin}
end

if admin = admin_http
  spawn admin.start
end

DRAIN_TIMEOUT = 120.seconds

stopped = Channel(Nil).new
stopping = Atomic(Bool).new(false)
abort_drain = Atomic(Bool).new(false)
Process.on_terminate do
  if stopping.swap(true)
    if !abort_drain.swap(true)
      Log.warn { "Second termination signal received; stopping drain" }
    end
    next
  end
  spawn do
    if config.drain_on_shutdown && (cluster = server.cluster)
      begin
        cluster.drain
        deadline = Time.instant + DRAIN_TIMEOUT
        until cluster.drained? || abort_drain.get
          if Time.instant >= deadline
            Log.warn { "Drain on shutdown timed out after #{DRAIN_TIMEOUT.total_seconds.to_i}s" }
            break
          end
          sleep 100.milliseconds
        end
      rescue ex
        # This may be the only node, or the store/cluster may be unreachable.
        Log.warn { "Drain on shutdown failed: #{ex.message}" }
      end
    end
  ensure
    begin
      admin_http.try &.close
    rescue ex
      Log.warn { "Closing admin server: #{ex.message}" }
    end
    begin
      server.close
    rescue ex
      Log.warn { "Closing server: #{ex.message}" }
    end
    stopped.close
  end
end

# After `on_terminate`, which would take this signal as a reason to stop.
# ameba:disable Lint/SignalTrap
Signal::HUP.trap { spawn { server.secrets.try(&.reload(server, force: true)) } }

Tremula::ProcessMemory.pace_collections
begin
  server.start
rescue ex : Tremula::Storage::FormatError
  abort "tremula: #{ex.message}"
rescue ex : Tremula::Error
  # It may have been stopped before it had joined the cluster.
  raise ex unless stopping.get
end
# The accept loop ends before the server has left the cluster.
if stopping.get
  stopped.receive?
elsif failure = server.failure
  abort "tremula: #{failure.message}"
else
  Log.error { "Server stopped unexpectedly" }
  exit 1
end
