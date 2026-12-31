require "file_utils"
require "./network_helper"

private def value_of(client : Tremula::Client, path : String) : Tremula::Value
  client.get(path, consistency: "primary")
end

private def keys(count : Int32 = 16) : Array(String)
  Array.new(count) { |i| "k#{i}" }
end

# A cluster whose nodes have journals, and whose files are gone afterwards.
private def with_journals(size : Int32, recovery_wait : Time::Span = 1.minute, journal_sync : Bool = false, failover_timeout : Time::Span? = nil, **options, & : SplitCluster ->) : Nil
  directory = File.tempname("tremula", "journals")
  cluster = SplitCluster.new(0, **options) { |settings| failover_timeout.try { |time| settings.failover_timeout = time } }
  cluster.journals = directory
  cluster.recovery_wait = recovery_wait
  cluster.journal_sync = journal_sync
  begin
    size.times { cluster.add }
    cluster.settle
    yield cluster
  ensure
    cluster.close
    FileUtils.rm_rf(directory)
  end
end

private def journal_files(cluster : TestCluster) : Array(String)
  Dir.glob(File.join(cluster.journals.not_nil!, "*", "*.log"))
end

# Writes all of them together. While the object store is down, that has to be done before the leases
# are over, no matter how busy the machine is.
private def at_once(keys : Array(String), &block : String ->) : Nil
  done = Channel(Exception?).new
  keys.each do |key|
    spawn do
      block.call(key)
      done.send(nil)
    rescue ex
      done.send(ex)
    end
  end
  keys.size.times { done.receive.try { |ex| raise ex } }
end

# Reads in a way that waits for a primary.
private def patiently(span : Time::Span = 20.seconds, & : -> Tremula::Value) : Tremula::Value
  result : Tremula::Value = nil
  eventually(span) do
    result = yield
    true
  rescue Tremula::ClientError
    false
  end
  result
end

describe "A node with a journal" do
  {1, 2, 3}.each do |size|
    it "loses nothing if all #{size} crash at once, and the object store lacks the latest writes" do
      with_journals(size, lease_ttl: 20.seconds) do |cluster|
        client = cluster.client(cluster.servers[0])
        client.set("before", 1_i64, consistency: "durable")
        # One node alone has nobody else who could confirm writes.
        consistency = size == 1 ? "eventual" : "replicated"
        cluster.stores.each_value(&.unreachable = true)
        30.times do |i|
          client.incr("n#{i}", i.to_i64, consistency: consistency)
          client.call("list.push", "l#{i}", [i.to_i64] of Tremula::Value, options(consistency: consistency))
        end
        stopped = cluster.servers.dup
        stopped.each(&.abort)

        started = Time.instant
        servers = stopped.map { |server| cluster.restart(server) }
        client = cluster.client(servers[0])
        # They are there from the start, not only after a while.
        30.times do |i|
          patiently { value_of(client, "l#{i}") }.should eq [i.to_i64]
          patiently { value_of(client, "n#{i}") }.should eq i
        end
        # Nobody waits for leases of nodes that are certainly gone.
        (Time.instant - started).should be < 10.seconds
        value_of(client, "before").should eq 1
        cluster.settle
        eventually { cluster.alive.none? { |server| cluster.node(server).lost_writes? } }
        30.times { |i| value_of(client, "n#{i}").should eq i }
        cluster.check_copies if size > 1
      end
    end
  end

  it "returns what only it had, even if it crashed before it was back" do
    with_journals(5, recovery_wait: 100.milliseconds, lease_ttl: 1.5.seconds) do |cluster|
      d, e = cluster.primary("k"), cluster.replica("k")
      others = cluster.servers - [d, e]
      a = others[0]
      cluster.client(a).incr("k.n", 1_i64)
      cluster.client(a).set("k.x", 1_i64)
      eventually { cluster.node(d).slots.all? { |slot| !slot.role.primary? || slot.settled == slot.log.last_seq } }
      {d, e}.each { |server| cluster.stores[server].unreachable = true }
      cluster.client(d).incr("k.n", 10_i64)
      cluster.client(d).set("k.x", 2_i64)
      cluster.client(d).set("k.y", 2_i64)
      cluster.split(others, [d, e])
      {d, e}.each(&.abort)

      cluster.client(a).incr("k.n", 100_i64)
      cluster.client(a).set("k.x", 3_i64)
      cluster.heal
      {d, e}.each { |server| cluster.restart(server) }
      eventually(15.seconds) { value_of(cluster.client(a), "k.n") == 111 }
      eventually { value_of(cluster.client(a), "k.y") == 2 }
      value_of(cluster.client(a), "k.x").should eq 3
      cluster.settle
      cluster.check_copies
      eventually { cluster.alive.none? { |server| cluster.node(server).lost_writes? } }
      value_of(cluster.client(a), "k.n").should eq 111
      cluster.alive.sum { |server| cluster.node(server).conflicting_writes }.should eq 1
    end
  end

  it "isn't gone on without if only it has the latest writes" do
    with_journals(3, lease_ttl: 1.5.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      cluster.stores.each_value(&.unreachable = true)
      at_once(keys) { |key| client.incr("#{key}.n", 5_i64) }
      primary, replica = cluster.primary("k1"), cluster.replica("k1")
      other = (cluster.servers - [primary, replica])[0]
      cluster.servers.dup.each(&.abort)

      # The leases are over long before this ends, but this one can't know what the others had.
      client = cluster.client(cluster.restart(other))
      answer = Channel(Tremula::Value).new
      spawn { answer.send(patiently(40.seconds) { client.incr("k1.n") }) }
      select
      when value = answer.receive
        fail "It went on without the others, and has #{value}"
      when timeout(3.seconds)
      end
      # One of them is enough.
      cluster.restart(replica)
      answer.receive.should eq 6
      keys.each { |key| patiently { value_of(client, "#{key}.n") }.should eq(key == "k1" ? 6 : 5) }
    end
  end

  it "has the writes that others confirmed, even if it is the only one that comes back" do
    with_journals(3, recovery_wait: 100.milliseconds, lease_ttl: 1.5.seconds) do |cluster|
      primary = cluster.servers[0]
      client = cluster.client(primary)
      mine = keys(64).select { |key| cluster.primary(key) == primary }
      mine.should_not be_empty
      cluster.stores.each_value(&.unreachable = true)
      at_once(mine) { |key| client.incr("#{key}.n", 5_i64) }
      cluster.servers.dup.each(&.abort)

      client = cluster.client(cluster.restart(primary))
      mine.each { |key| patiently { value_of(client, "#{key}.n") }.should eq 5 }
    end
  end

  it "is gone on without if it doesn't come back" do
    with_journals(3, recovery_wait: 1.second, lease_ttl: 1.5.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      client.incr("k1.n", 1_i64, consistency: "durable")
      cluster.stores.each_value(&.unreachable = true)
      client.incr("k1.n", 5_i64)
      primary, replica = cluster.primary("k1"), cluster.replica("k1")
      other = (cluster.servers - [primary, replica])[0]
      cluster.servers.dup.each(&.abort)
      client = cluster.client(cluster.restart(other))
      patiently { client.incr("k1.n", 100_i64) }.should eq 101
      # What it had still counts when it does.
      cluster.restart(replica)
      eventually(20.seconds) { value_of(client, "k1.n") == 106 }
    end
  end

  it "has eventual writes from when they are answered" do
    with_journals(1, lease_ttl: 20.seconds) do |cluster|
      20.times do |i|
        server = cluster.alive[0]
        client = cluster.client(server)
        patiently { client.incr("n", consistency: "eventual") }.should eq i + 1
        server.abort
        cluster.restart(server)
      end
    end
  end

  it "confirms writes that wait for the disk" do
    with_journals(3, lease_ttl: 20.seconds, journal_sync: true) do |cluster|
      client = cluster.client(cluster.servers[0])
      100.times { |i| client.incr("n#{i}", i.to_i64) }
      # Nothing waits for one that has failed.
      cluster.servers.each { |server| cluster.node(server).@disk.not_nil!.@file.not_nil!.close }
      100.times { |i| client.incr("n#{i}").should eq i + 1 }
      eventually { cluster.servers.all? { |server| cluster.node(server).journal_healthy? } }
      cluster.stores.each_value(&.unreachable = true)
      100.times { |i| client.incr("n#{i}").should eq i + 2 }
      stopped = cluster.servers.dup
      stopped.each(&.abort)
      client = cluster.client(stopped.map { |server| cluster.restart(server) }[0])
      100.times { |i| patiently { value_of(client, "n#{i}") }.should eq i + 2 }
    end
  end

  it "doesn't let the journal grow, and leaves none when it is stopped" do
    with_journals(3, lease_ttl: 10.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      text = "x" * 200_000
      600.times { |i| client.set("k#{i % 20}", text) }
      eventually { cluster.alive.all? { |server| cluster.node(server).journal_bytes < 40_000_000 } }
      cluster.servers.each { |server| cluster.node(server).journal_healthy?.should be_true }
      cluster.servers.each(&.close)
      journal_files(cluster).should be_empty
      server = cluster.restart(cluster.servers[0])
      patiently { value_of(cluster.client(server), "k3") }.should eq text
    end
  end

  it "can be stopped right after it has started again" do
    with_journals(2, lease_ttl: 20.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      cluster.stores.each_value(&.unreachable = true)
      30.times { |i| client.incr("n#{i}", i.to_i64) }
      stopped = cluster.servers.dup
      stopped.each(&.abort)

      # What was in the journals hasn't been given to the primaries yet.
      servers = stopped.map { |server| cluster.restart(server) }
      eventually { servers.all? { |server| cluster.node(server).@joined } }
      servers.each do |server|
        began = Time.instant
        server.close
        (Time.instant - began).should be < 3.seconds
      end
      journal_files(cluster).should be_empty
      client = cluster.client(cluster.restart(stopped[0]))
      30.times { |i| patiently { value_of(client, "n#{i}") }.should eq i }
    end
  end

  it "goes on without the disk" do
    with_journals(2, lease_ttl: 10.seconds) do |cluster|
      a, b = cluster.servers
      disks = cluster.servers.map { |server| cluster.node(server).@disk.not_nil! }
      disks.each { |disk| disk.@file.not_nil!.close }
      cluster.client(a).set("k", 1_i64)
      # They start new files soon.
      eventually { disks.all? { |disk| disk.healthy? && disk.@number == 2 } }
      cluster.stores.each_value(&.unreachable = true)
      cluster.client(a).set("k", 2_i64)
      cluster.servers.each(&.abort)
      again = {a, b}.map { |server| cluster.restart(server) }
      patiently { value_of(cluster.client(again[0]), "k") }.should eq 2
    end
  end

  it "keeps writing when it had to join again" do
    # A failover can't be recorded without the object store, and writes would wait for it: not because of a busy machine
    with_journals(3, lease_ttl: 2.seconds, failover_timeout: 240.milliseconds) do |cluster|
      a, b, c = cluster.servers
      old = cluster.node(c).id
      cluster.stores[c].unreachable = true
      cluster.split([a, b], [c])
      eventually(20.seconds) { !cluster.manifest.nodes.has_key?(old) }
      cluster.stores[c].unreachable = false
      cluster.heal
      eventually(20.seconds) { cluster.node(c).id != old && cluster.node(c).ready? }
      cluster.settle
      eventually { cluster.node(c).journal_healthy? == true }
      cluster.stores.each_value(&.unreachable = true)
      client = cluster.client(a)
      at_once(keys) { |key| client.set(key, 5_i64) }
      cluster.servers.each(&.abort)
      again = [a, b, c].map { |server| cluster.restart(server) }
      keys.each { |key| patiently { value_of(cluster.client(again[0]), key) }.should eq 5 }
    end
  end

  # More of them can find what is rare: CRASH_SEEDS=200
  (ENV["CRASH_SEEDS"]?.try(&.to_i) || 6).times do |seed|
    it "never loses or repeats a write, whatever crashes (#{seed})" do
      rng = Random.new(seed)
      with_journals(rng.rand(1..4), lease_ttl: 1.5.seconds) do |cluster|
        load = CrashWorkload.new(cluster, keys)
        8.times do
          sleep rng.rand(20..400).milliseconds
          running = cluster.alive
          case rng.rand(5)
          when 0
            down = rng.next_bool
            cluster.stores.each_value(&.unreachable = down)
          when 1
            running.each(&.abort)
          when 2
            running.sample(rng).abort unless running.empty?
          when 3
            nodes = running.shuffle(rng)
            cluster.split(nodes[...nodes.size // 2], nodes[(nodes.size // 2)..])
          else
            cluster.stores.each_value(&.unreachable = false)
            cluster.heal
          end
          sleep rng.rand(0..200).milliseconds
          cluster.restart_all if rng.rand(3) > 0
        end
        cluster.stores.each_value(&.unreachable = false)
        cluster.heal
        cluster.restart_all
        load.stop
        cluster.settle(30.seconds)
        eventually(20.seconds) { cluster.alive.none? { |server| cluster.node(server).lost_writes? } }
        load.check
        cluster.check_copies if cluster.alive.size > 1
      end
    end
  end
end

class SplitCluster
  # Starts all nodes again that aren't running.
  def restart_all : Nil
    running = alive.map { |server| @names[server] }
    (@names.values.uniq! - running).each { |name| add(name: name) }
  end
end

# Clients that repeat their writes at any node until they have an answer, like `ClusterClient`.
class CrashWorkload
  @confirmed = Hash(String, Array(Int64)).new { |hash, key| hash[key] = Array(Int64).new }
  @counts = Hash(String, Int64).new(0_i64)
  @number = Atomic(Int64).new(0_i64)
  @mutex = Mutex.new
  @stopped = false
  @running = 0
  @problems = Array(String).new

  def initialize(@cluster : SplitCluster, @keys : Array(String), fibers : Int32 = 8)
    fibers.times { |i| spawn write("session#{i}") }
    @running = fibers
  end

  private def write(session : String) : Nil
    id = 0_i64
    clients = Hash(Tremula::Server, Tremula::Client).new
    until @stopped
      id += 1
      key = @keys.sample
      number = @number.add(1)
      if number % 2 == 0
        repeat("list.push", "#{key}.list", [number] of Tremula::Value, session, id, clients)
        @mutex.synchronize { @confirmed[key] << number }
      else
        repeat("incr", "#{key}.count", nil, session, id, clients)
        @mutex.synchronize { @counts[key] += 1 }
      end
      sleep 1.millisecond
    end
  rescue ex
    @mutex.synchronize { @problems << ex.inspect_with_backtrace }
  ensure
    clients.try(&.each_value(&.close))
    @mutex.synchronize { @running -= 1 }
  end

  private def repeat(op : String, path : String, value : Tremula::Value, session : String, id : Int64, clients : Hash(Tremula::Server, Tremula::Client)) : Nil
    write_id = [session, id, id] of Tremula::Value
    deadline = Time.instant + 40.seconds
    loop do
      # Mostly the same one, so that this doesn't use up the ports of the machine.
      server = clients.first_key?
      if server.nil? || server.closed? || clients[server].closed?
        clients.each_value(&.close)
        clients.clear
        server = @cluster.alive.sample
        clients[server] = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
      end
      clients[server].call(op, path, value, options(write_id: write_id))
      return
    rescue ex : IO::Error | Tremula::ClientError | IndexError | NilAssertionError
      raise ex if ex.is_a?(Tremula::ClientError) && !ex.code.in?("TRYAGAIN", "CLOSED")
      raise ex if Time.instant > deadline
      sleep 10.milliseconds
    end
  end

  def stop : Nil
    @stopped = true
    eventually(60.seconds) { @running == 0 }
  rescue ex
    @cluster.alive.each { |server| STDERR.puts @cluster.describe(@cluster.node(server)) }
    raise ex
  end

  def check : Nil
    @problems.first(3).should be_empty
    client = @cluster.client(@cluster.alive[0])
    @keys.each do |key|
      list = (client.get("#{key}.list", consistency: "primary").as?(Array(Tremula::Value)) || [] of Tremula::Value).map(&.as(Int64))
      (@confirmed[key] - list).should be_empty
      list.size.should eq list.uniq.size
      (list - @confirmed[key]).should be_empty
      (client.get("#{key}.count", consistency: "primary") || 0_i64).should eq @counts[key]
    end
  end
end
