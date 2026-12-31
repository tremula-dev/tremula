require "socket"
require "./cluster_helper"

# The way from one node to another, which can fail like a network does.
class TestLink
  enum State
    Open
    # Nothing arrives, but nobody notices: connections stay open, and what was sent arrives
    # once the link works again.
    Dropping
    # Connections are closed, and new ones are refused.
    Refusing
  end

  getter state = State::Open
  # Whether only the replies get lost.
  @replies_only = false
  @listener : TCPServer
  @sockets = Set(TCPSocket).new
  @mutex = Mutex.new
  @closed = false
  @port : Int32

  def initialize(@target : Int32)
    @listener = TCPServer.new("127.0.0.1", 0)
    @port = @listener.local_address.port
    listen(@listener)
  end

  # Nobody listens at the second one.
  def port : Int32
    @state.refusing? ? 1 : @port
  end

  def set(state : State, replies_only : Bool = false) : Nil
    @replies_only = replies_only
    @state = state
    close_sockets if state.refusing?
  end

  private def listen(listener : TCPServer) : Nil
    spawn do
      while client = listener.accept?
        spawn serve(client)
      end
    end
  end

  private def serve(client : TCPSocket) : Nil
    server = TCPSocket.new("127.0.0.1", @target)
    client.tcp_nodelay = server.tcp_nodelay = true
    @mutex.synchronize { @sockets << client << server }
    spawn { pass(client, server, false) }
    spawn { pass(server, client, true) }
  rescue IO::Error
    client.close
  end

  private def pass(from : TCPSocket, to : TCPSocket, replies : Bool) : Nil
    buffer = Bytes.new(65_536)
    loop do
      size = from.read(buffer)
      # The end of a connection doesn't get through either.
      while !@closed && @state.dropping? && (replies || !@replies_only)
        sleep 1.millisecond
      end
      break if size == 0
      to.write(buffer[0, size])
      to.flush
    end
  rescue IO::Error
  ensure
    @mutex.synchronize { @sockets.delete(from); @sockets.delete(to) }
    from.close
    to.close
  end

  private def close_sockets : Nil
    sockets = @mutex.synchronize { @sockets.to_a }
    sockets.each { |socket| socket.close rescue nil }
  end

  def close : Nil
    @closed = true
    @listener.close
    close_sockets
  end
end

class Tremula::Cluster::PeerPool
  # Where connections to a node really go to. This is for all of them, because a node connects to others
  # before anyone has a chance to change something about it.
  class_property detour : Proc(PeerPool, NodeInfo, Int32?)?

  def connect(node : NodeInfo, timeout : Time::Span = CONNECT_TIMEOUT) : Client
    port = PeerPool.detour.try(&.call(self, node))
    # Nobody waits for the reply of the network for longer than for that of a node.
    previous_def(port ? node.copy_with(port: port) : node, timeout)
  end
end

# A cluster whose nodes can be cut off from each other. Clients aren't affected.
class SplitCluster < TestCluster
  @links = Hash({Tremula::Server, Tremula::Server}, TestLink).new
  @links_mutex = Mutex.new
  # Where each server listens, or did before it was stopped.
  @ports = Hash(Tremula::Server, Int32).new
  @pools = Hash(UInt64, Tremula::Server).new

  # Waits until both servers are known. A connection past the link between them couldn't be cut.
  private def port(pool : Tremula::Cluster::PeerPool, info : Tremula::Cluster::NodeInfo) : Int32?
    100.times do
      from, to = @links_mutex.synchronize { {@pools[pool.object_id]?, @ports.key_for?(info.port)} }
      return link(from, to).port if from && to
      sleep 2.milliseconds
    end
    raise IO::Error.new("There is no way to #{info.id} yet")
  end

  def add(auth : Tremula::Security::AuthManager = Tremula::Security::AuthManager.new, idle_timeout : Time::Span? = nil, name : String = "n#{@servers.size}") : Tremula::Server
    Tremula::Cluster::PeerPool.detour = ->(pool : Tremula::Cluster::PeerPool, info : Tremula::Cluster::NodeInfo) { port(pool, info).as(Int32?) }
    server = super
    @links_mutex.synchronize do
      @ports[server] = server.port.not_nil!
      @pools[node(server).peers.object_id] = server
    end
    server
  end

  def link(from : Tremula::Server, to : Tremula::Server) : TestLink
    @links_mutex.synchronize { @links[{from, to}] ||= TestLink.new(@ports[to]) }
  end

  # Cuts the connections between two nodes.
  def cut(a : Tremula::Server, b : Tremula::Server, state : TestLink::State = :dropping) : Nil
    link(a, b).set(state)
    link(b, a).set(state)
  end

  # Splits the network, so that each node only reaches those in its own group.
  def split(*groups : Array(Tremula::Server), state : TestLink::State = :dropping) : Nil
    split(groups.to_a, state)
  end

  def split(groups : Array(Array(Tremula::Server)), state : TestLink::State = :dropping) : Nil
    @servers.each_with_index do |a, i|
      @servers.each_with_index do |b, j|
        next unless i < j
        together = groups.any? { |group| group.includes?(a) && group.includes?(b) }
        cut(a, b, together ? TestLink::State::Open : state)
      end
    end
  end

  def heal : Nil
    split([@servers])
  end

  # Also waits for nodes that still carry out what they have planned with an earlier manifest: without
  # the object store, that can't end. Says what is still going on if it takes too long.
  def settle(timeout : Time::Span = 20.seconds) : Nil
    eventually(timeout) { settled? && alive.all? { |server| idle?(node(server)) } && settled? }
  rescue ex
    alive.each { |server| STDERR.puts describe(node(server)) }
    raise ex
  end

  def describe(node : Tremula::Cluster::Node) : String
    manifest = node.manifest
    copies = node.slots.map { |slot| "#{slot.role.to_s[0]}#{slot.settled}/#{slot.stored}/#{slot.committed}/#{slot.log.last_seq}" }
    slots = manifest.slots.map do |slot|
      "#{slot.primary.try(&.[0, 2])}(#{slot.term}) in #{slot.in_sync.map(&.[0, 2])} learning #{slot.learners.map(&.[0, 2])} backups #{slot.backups.map(&.[0, 2])}"
    end
    replicas = node.@replicators.map do |id, replicator|
      progress = replicator.@progress.map do |number, state|
        slot = node.slots[number]
        "#{number}:#{state.phase}(#{state.sent}, acked #{slot.acked(id)}, required #{slot.@required.includes?(id)}, complete #{slot.@complete.includes?(id)}, term #{state.term}/#{slot.term}, since #{state.since}/#{slot.held_since(id)})"
      end
      "to #{id}: silent for #{replicator.silence}, loads #{replicator.@queued_loads}, #{progress.join(" ")}"
    end
    slots.concat(replicas)
    slots << "joining #{node.@joining}, unsettled #{node.@unsettled}, blocked #{node.@blocked.size}, #{idle?(node) ? "idle" : "managing slots"}"
    "#{node.id}: epoch #{manifest.epoch}, ready #{node.ready?}, leased #{node.leased?}, monitor #{standing(node.@council)}, voters #{manifest.voters}, nodes #{manifest.nodes.keys}\n  #{copies.join(" ")}\n  #{slots.join("\n  ")}"
  end

  private def idle?(node : Tremula::Cluster::Node) : Bool
    free = Channel(Nil).new(1)
    spawn { node.@managing.synchronize { free.send(nil) } }
    select
    when free.receive then true
    when timeout(1.second) then false
    end
  end

  # Why a node may not come back.
  private def standing(council : Tremula::Cluster::Council) : String
    now = Tremula::Cluster.clock
    lines = council.@lines.map do |id, line|
      "#{id[0, 2]} silent #{line.silence} permit #{line.permit_until.get - now} reported #{line.reports[council.id]?.try { |report| report.ago.try { |ago| ago + now - report.at } }}"
    end
    "busy #{council.@busy.get}, retry #{council.@retry_at - now}, failures #{council.@failures}, vote #{council.@vote.epoch}, connected since #{council.@connected_since.try { |at| now - at }}, #{lines}"
  end

  def close : Nil
    super
    @links.each_value(&.close)
    Tremula::Cluster::PeerPool.detour = nil
  end
end

def with_split_cluster(size : Int32, failover_timeout : Time::Span? = nil, **options, &)
  cluster = SplitCluster.new(size, **options) { |settings| failover_timeout.try { |timeout| settings.failover_timeout = timeout } }
  begin
    yield cluster
  ensure
    cluster.close
  end
end

# Clients at every node that add unique numbers to lists and count them, each number once.
# Remembers what was confirmed, and what primaries said while that went on.
class Workload
  getter confirmed = Hash(String, Set(Int64)).new { |hash, key| hash[key] = Set(Int64).new }
  getter problems = Array(String).new
  getter longest = Hash(Tremula::Server, Float64).new(0.0)
  getter finished = Hash(Tremula::Server, Int32).new(0)
  # Whether confirmed writes may be missing for a while, as long as they come back.
  property? gaps = false
  @counts = Hash(String, Int64).new(0_i64)
  @number = Atomic(Int64).new(0_i64)
  @stopped = false
  @running = 0
  @mutex = Mutex.new
  @clients = Array(Tremula::Client).new

  def initialize(@cluster : TestCluster, @keys : Array(String), @consistency : String = "replicated", fibers : Int32 = 4)
    @cluster.servers.each do |server|
      client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
      @clients << client
      fibers.times { spawn write(server, client) }
      spawn read(server)
      @running += fibers + 1
    end
  end

  private def write(server : Tremula::Server, client : Tremula::Client) : Nil
    until @stopped
      key = @keys.sample
      number = @number.add(1)
      started = Time.instant
      if number % 2 == 0
        client.call("list.push", "#{key}.list", [number] of Tremula::Value, options(consistency: @consistency))
        @mutex.synchronize { @confirmed[key] << number }
      else
        client.incr("#{key}.count", consistency: @consistency)
        @mutex.synchronize { @counts[key] += 1 }
      end
      took = (Time.instant - started).total_milliseconds
      @mutex.synchronize do
        @finished[server] += 1
        @longest[server] = Math.max(@longest[server], took)
      end
      sleep 200.microseconds
    end
  rescue ex
    @mutex.synchronize { @problems << "write: #{ex.inspect}" }
  ensure
    @mutex.synchronize { @running -= 1 }
  end

  # Whatever a primary says has to include all that was confirmed before.
  private def read(server : Tremula::Server) : Nil
    client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
    until @stopped
      key = @keys.sample
      before = @mutex.synchronize { @counts[key] }
      begin
        seen = client.get("#{key}.count", consistency: "primary").as(Int64?) || 0_i64
        @mutex.synchronize { @problems << "#{key} was #{seen} after #{before} writes" } if seen < before && !gaps? && @consistency != "eventual"
      rescue Tremula::ClientError
        # There is no primary at the moment.
      end
      sleep 1.millisecond
    end
  rescue ex
    @mutex.synchronize { @problems << "read: #{ex.inspect}" }
  ensure
    client.try(&.close)
    @mutex.synchronize { @running -= 1 }
  end

  # Forgets how long writes took until now.
  def reset : Nil
    @mutex.synchronize do
      @longest.clear
      @finished.clear
    end
  end

  # Waits until clients at all of the servers get writes done.
  def progress(servers : Enumerable(Tremula::Server), count : Int32 = 50) : Nil
    reset
    eventually(10.seconds) { servers.all? { |server| finished[server] >= count } }
  end

  # Waits until all writes are done.
  def stop(timeout : Time::Span = 20.seconds) : Nil
    @stopped = true
    eventually(timeout) { @running == 0 }
    @clients.each(&.close)
  end

  # Everything has to be there exactly once.
  def check : Nil
    @problems.first(5).should be_empty
    client = @cluster.client(@cluster.alive[0])
    @keys.each do |key|
      list = (client.get("#{key}.list", consistency: "primary").as?(Array(Tremula::Value)) || [] of Tremula::Value).map(&.as(Int64))
      list.size.should eq list.to_set.size
      missing = @confirmed[key] - list.to_set
      if !missing.empty? && ENV["SPLIT_DEBUG"]?
        slot = Tremula::ShardRouter.new(16).route(key).slot
        STDERR.puts "MISSING #{key} slot #{slot} #{missing.first(5)} lost #{@cluster.alive.map { |s| @cluster.node(s).lost_writes? }}"
        3.times do
          sleep 1.second
          now = client.get("#{key}.list", consistency: "primary").as?(Array(Tremula::Value)).try(&.map(&.as(Int64)).to_set) || Set(Int64).new
          STDERR.puts "  later: #{(@confirmed[key] - now).first(5)}"
        end
      end
      fail("#{key} lacks #{missing.size} of #{@confirmed[key].size} confirmed writes, such as #{missing.first(5)}") unless missing.empty?
      count = client.get("#{key}.count", consistency: "primary").as?(Int64) || 0_i64
      if count != @counts[key] && ENV["SPLIT_DEBUG"]?
        STDERR.puts "MISSING #{key} slot #{Tremula::ShardRouter.new(16).route(key).slot} count #{count} of #{@counts[key]} lost #{@cluster.alive.map { |s| @cluster.node(s).lost_writes? }} abandoned #{@cluster.alive.map { |s| @cluster.node(s).abandoned_writes }}"
        3.times do
          sleep 1.second
          STDERR.puts "  later: #{client.get("#{key}.count", consistency: "primary")}"
        end
      end
      count.should eq @counts[key]
    end
  end
end
