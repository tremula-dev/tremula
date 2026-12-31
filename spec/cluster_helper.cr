require "spec"
require "../src/tremula-server"

# An object store that can fail, stall, or disappear for one node.
class FaultyStore
  include ObjectStore

  property? unreachable = false
  # Objects with this prefix can be created even so.
  property writable : String?
  # Objects with this prefix can't be read.
  property unreadable : String?
  # How long everything takes.
  property delay : Time::Span? = nil
  # Called with the name of each object before it is created.
  property before_create : Proc(String, Nil)?
  # Called afterwards. Raising here hides from the node that it was.
  property after_create : Proc(String, Nil)?

  def initialize(@store : ObjectStore)
  end

  private def check : Nil
    @delay.try { |span| sleep span }
    raise ObjectStore::Error.new("The object store can't be reached") if unreachable?
  end

  def get(path : String) : Bytes
    check
    @store.get(path)
  end

  def get_if_exists(path : String) : Bytes?
    check
    raise ObjectStore::Error.new("#{path} can't be read") if @unreadable.try { |prefix| path.starts_with?(prefix) }
    @store.get_if_exists(path)
  end

  def put(path : String, data : Bytes) : Nil
    check
    @store.put(path, data)
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    check unless @writable.try { |prefix| path.starts_with?(prefix) }
    @before_create.try(&.call(path))
    created = @store.put_if_absent(path, data)
    @after_create.try(&.call(path))
    created
  end

  def list(prefix : String = "") : Array(String)
    check
    @store.list(prefix)
  end

  def exists?(path : String) : Bool
    check
    @store.exists?(path)
  end

  def delete(path : String) : Nil
    check
    @store.delete(path)
  end
end

# A cluster within this process, with times short enough for specs.
class TestCluster
  getter store = ObjectStore::MemoryObjectStore.new
  getter servers = Array(Tremula::Server).new
  getter stores = Hash(Tremula::Server, FaultyStore).new
  @clients = Hash(Tremula::Server, Tremula::Client).new

  def initialize(size : Int32 = 0, @slots : Int32 = 16, @replication_factor : Int32 = 2, @lease_ttl : Time::Span = 700.milliseconds, &@configure : Tremula::Cluster::Settings -> Nil)
    size.times { add }
    settle if size > 0
  end

  def self.new(size : Int32 = 0, **options)
    new(size, **options) { }
  end

  def settings : Tremula::Cluster::Settings
    settings = Tremula::Cluster::Settings.new
    settings.slots = @slots
    settings.depth_rules = {"sessions" => 2}
    settings.replication_factor = @replication_factor
    settings.lease_ttl = @lease_ttl
    settings.flush_interval = 30.milliseconds
    settings.heartbeat = 20.milliseconds
    settings.poll_interval = 50.milliseconds
    settings.replica_timeout = 300.milliseconds
    settings.request_timeout = 3.seconds
    # Most specs are about what happens to writes that depend on the nodes, or that wait.
    settings.write_consistency = "replicated"
    settings.store_timeout = 1.minute
    settings.write_timeout = 1.minute
    @configure.call(settings)
    settings
  end

  # Called with the object store of each new node before that is started.
  property on_add : Proc(FaultyStore, Nil)?
  # With this, every node keeps a journal in a directory of its own.
  property journals : String?
  property? journal_sync = false
  property recovery_wait : Time::Span = 1.minute
  # What the next nodes can use, as if they were another version.
  property formats : Range(Int32, Int32) = Tremula::Storage::Format::ALL
  property peer_secrets : Array(String)?
  property max_connections = 0
  property max_memory = 0_i64
  property eviction = Tremula::EvictionPolicy::NoEviction
  @names = Hash(Tremula::Server, String).new

  # Starts a node, or, with `name`, the next run of one that isn't running any more.
  def add(auth : Tremula::Security::AuthManager = Tremula::Security::AuthManager.new, idle_timeout : Time::Span? = nil, name : String = "n#{@servers.size}") : Tremula::Server
    faulty = FaultyStore.new(@store)
    @on_add.try(&.call(faulty))
    settings = self.settings
    @journals.try { |directory| settings.journal ||= File.join(directory, name) }
    settings.journal_sync = journal_sync?
    settings.recovery_wait = @recovery_wait
    settings.formats = @formats
    engine = Tremula::Engine.new(shard_count: @slots, max_memory_bytes: @max_memory, eviction_policy: @eviction) if @max_memory > 0
    server = Tremula::Server.new(
      port: 0, storage: Tremula::Storage::ObjectStorage.new(faulty), settings: settings, engine: engine,
      node_name: name, workers: 2, auth: auth, idle_timeout: idle_timeout, max_connections: @max_connections, peer_secrets: @peer_secrets
    )
    @servers << server
    @stores[server] = faulty
    @names[server] = name
    spawn do
      server.start
    rescue ex
      # It may have been aborted before it was in the cluster.
      raise ex unless server.closed?
    end
    server
  end

  # Starts the program of a node again that was aborted.
  def restart(server : Tremula::Server) : Tremula::Server
    add(name: @names[server])
  end

  def node(server : Tremula::Server) : Tremula::Cluster::Node
    server.cluster.not_nil!
  end

  # Keeps nodes from reaching the object store while the block runs. With one or two nodes, no
  # one can take over from another one then.
  def without_store(& : ->) : Nil
    @stores.each_value(&.unreachable = true)
    yield
  ensure
    @stores.each_value(&.unreachable = false)
  end

  def client(server : Tremula::Server) : Tremula::Client
    client = @clients[server]?
    return client if client && !client.closed?
    @clients[server] = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
  end

  def alive : Array(Tremula::Server)
    @servers.reject(&.closed?)
  end

  def manifest : Tremula::Cluster::Manifest
    Tremula::Cluster::Control.latest(Tremula::Storage::ObjectStorage.new(@store)).not_nil!
  end

  # Waits until every slot has all its copies, evenly spread, and every node knows.
  # Also waits for nodes that still carry out what they have planned with an earlier manifest.
  def settle(timeout : Time::Span = 20.seconds) : Nil
    eventually(timeout) { settled? && alive.all? { |server| idle?(node(server)) } && settled? }
  end

  protected def idle?(node : Tremula::Cluster::Node) : Bool
    free = Channel(Nil).new(1)
    spawn { node.@managing.synchronize { free.send(nil) } }
    select
    when free.receive then true
    when timeout(1.second) then false
    end
  end

  def settled? : Bool
    manifest = self.manifest
    nodes = alive.map { |server| node(server) }
    return false unless manifest.nodes.keys.sort! == nodes.map(&.id).sort!
    copies = Math.min(@replication_factor, nodes.size)
    manifest.slots.each do |slot|
      return false unless slot.in_sync.size == copies - 1 && slot.learners.empty?
      return false unless slot.primary
    end
    nodes.all? do |node|
      node.ready? && node.manifest.epoch == manifest.epoch && manifest.slots.each_with_index.all? do |slot, id|
        mine = node.slots[id]
        slot.primary == node.id ? mine.role.primary? : slot.holds?(node.id) ? mine.role.replica? : mine.role.none?
      end
    end && nodes.all? do |node|
      # Nothing is about to move.
      none = Set(Tremula::Cluster::Planner::Copy).new
      Tremula::Cluster::Planner.handoffs(manifest, node.id, 1).empty? && !Tremula::Cluster::Planner.adjust(manifest.copy, node.id, none, none)
    end
  end

  # The server that is the primary for `path`.
  def primary(path : String) : Tremula::Server
    slot = node(alive.first).engine.router.route(path).slot.not_nil!
    id = manifest.slots[slot].primary
    alive.find! { |server| node(server).id == id }
  end

  def replica(path : String) : Tremula::Server
    slot = node(alive.first).engine.router.route(path).slot.not_nil!
    id = manifest.slots[slot].in_sync.first
    alive.find! { |server| node(server).id == id }
  end

  # All copies of a slot must have the same content once nothing is written any more.
  def check_copies : Nil
    nodes = alive.map { |server| node(server) }
    @slots.times do |id|
      eventually do
        copies = nodes.map(&.slots[id]).reject(&.role.none?)
        states = copies.map { |slot| {slot.log.last_seq, slot.log.last_term, visible(slot.shard.get([] of Pathological::PathSegment))} }
        states.uniq.size <= 1
      end
    end
  end

  private def visible(value : Tremula::Value) : Tremula::Value
    value
  end

  def close : Nil
    @clients.each_value(&.close)
    # Nobody has to take over any more.
    @servers.each(&.abort)
  end
end

def eventually(timeout : Time::Span = 5.seconds, file = __FILE__, line = __LINE__, & : -> Bool) : Nil
  deadline = Time.instant + timeout
  until yield
    fail("This did not happen within #{timeout.total_seconds} seconds", file, line) if Time.instant > deadline
    sleep 5.milliseconds
  end
end

def with_cluster(size : Int32 = 0, **options, &)
  cluster = TestCluster.new(size, **options)
  begin
    yield cluster
  ensure
    cluster.close
  end
end

def options(**pairs) : Hash(String, Tremula::Value)
  hash = Hash(String, Tremula::Value).new
  pairs.each { |key, value| hash[key.to_s] = value }
  hash
end
