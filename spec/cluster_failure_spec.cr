require "./cluster_helper"

# Increments counters through random nodes until told to stop, and remembers what was
# confirmed.
private class Writer
  getter confirmed = Hash(String, Int64).new(0_i64)
  getter attempted = Hash(String, Int64).new(0_i64)
  getter failures = 0
  @stopped = Atomic(Bool).new(false)
  @done = Channel(Nil).new

  def initialize(@cluster : TestCluster, @name : String, @consistency : String, @keys : Int32 = 20)
    spawn run
  end

  private def run : Nil
    clients = Hash(Tremula::Server, Tremula::Client).new
    rng = Random.new
    until @stopped.get
      alive = @cluster.alive
      next sleep(1.millisecond) if alive.empty?
      server = alive.sample(rng)
      key = "#{@name}#{rng.rand(@keys)}"
      begin
        client = clients[server]?
        client = clients[server] = Tremula::Client.new("127.0.0.1", server.port.not_nil!) if client.nil? || client.closed?
        @attempted[key] += 1
        value = client.incr(key, consistency: @consistency)
        @confirmed[key] = Math.max(@confirmed[key], value)
      rescue IO::Error | Tremula::ClientError
        @failures += 1
        sleep 5.milliseconds
      end
    end
    clients.each_value(&.close)
    @done.send(nil)
  end

  def stop : Nil
    @stopped.set(true)
    @done.receive
  end

  # Every confirmed increment must still be there, and none may have happened twice.
  def check(cluster : TestCluster) : Nil
    client = cluster.client(cluster.alive.first)
    @confirmed.size.should be > 0
    @attempted.each do |key, attempts|
      value = client.get(key, consistency: "primary").as(Int64?) || 0_i64
      value.should be >= @confirmed[key]
      value.should be <= attempts
    end
  end
end

describe "A cluster in trouble" do
  it "keeps replicated writes when a node dies" do
    with_cluster(3) do |cluster|
      writer = Writer.new(cluster, "r", "replicated")
      2.times do
        sleep 200.milliseconds
        cluster.alive.sample.abort
        cluster.add
        cluster.settle
      end
      writer.stop
      writer.check(cluster)
      cluster.check_copies
    end
  end

  it "answers reads from replicas on any node until there is a new primary" do
    with_cluster(2, lease_ttl: 8.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      60.times { |i| client.set("sessions.s#{i}", i.to_i64, consistency: "replicated") }
      lost = cluster.primary("sessions.s0")
      slot = cluster.node(lost).engine.router.route("sessions.s0").slot.not_nil!
      cluster.without_store do
        lost.abort
        client = cluster.client(cluster.alive.first)
        60.times { |i| client.get("sessions.s#{i}").should eq i.to_i64 }
        client.children("sessions").size.should eq 60
        client.get("sessions").as(Hash(String, Tremula::Value)).size.should eq 60
        # Nobody has taken over yet.
        cluster.manifest.slots[slot].primary.should eq cluster.node(lost).id
        expect_raises(Tremula::ClientError, /TRYAGAIN/) { client.get("sessions.s0", consistency: "primary") }
      end
      client.get("sessions.s0", consistency: "primary").should eq 0
    end
  end

  it "tells subscribers when their query can't be repeated" do
    cluster = TestCluster.new(3, replication_factor: 1, lease_ttl: 8.seconds) { |settings| settings.request_timeout = 300.milliseconds }
    begin
      here, there, _ = cluster.servers
      # A query spanning slots across nodes, triggered by a mutation on `here` after `there` dies.
      trigger = (0..).each.map { |i| "sessions.t#{i}" }.find! { |path| cluster.primary(path) == here }
      client = cluster.client(here)
      sub = client.live_query("sessions")
      sub.receive?(2.seconds).as(Hash(String, Tremula::Value))["event"].should eq "initial"
      cluster.without_store do
        # Without a replica, the slots of this node have to wait for the object store.
        there.abort
        client.set(trigger, 1_i64, consistency: "eventual")
        event = nil
        until event && event["event"] == "closed"
          event = sub.receive?(5.seconds).as(Hash(String, Tremula::Value))
        end
        event["reason"].as(String).in?("failed", "node_lost").should be_true
      end

      # Also verify the "failed" close reason when re-evaluating a query raises an error.
      client.set("sessions.s0", {"items" => [1, 2]}, consistency: "eventual")
      sub2 = client.live_query("sessions.s0.items[0]")
      sub2.receive?(2.seconds).as(Hash(String, Tremula::Value))["event"].should eq "initial"
      client.set("sessions.s0.items", "not_a_list", consistency: "eventual")
      closed = sub2.receive?(2.seconds).as(Hash(String, Tremula::Value))
      closed["event"].should eq "closed"
      closed["reason"].should eq "failed"
    ensure
      cluster.close
    end
  end

  it "keeps durable writes when all nodes die" do
    with_cluster(2) do |cluster|
      writer = Writer.new(cluster, "d", "durable")
      sleep 300.milliseconds
      2.times do
        cluster.servers.each(&.abort)
        cluster.add
        cluster.add
        eventually(10.seconds) { cluster.settled? }
        sleep 100.milliseconds
      end
      writer.stop
      writer.check(cluster)
      cluster.check_copies
    end
  end

  it "keeps all writes when nodes leave in an orderly way" do
    with_cluster(2) do |cluster|
      writer = Writer.new(cluster, "e", "eventual")
      3.times do
        sleep 150.milliseconds
        cluster.add
        cluster.settle
        cluster.alive.first.close
        cluster.settle
      end
      writer.stop
      writer.check(cluster)
      cluster.check_copies

      # The last one leaves nothing behind but the object store.
      expected = cluster.client(cluster.alive.first).call("get", ".", opts: options(consistency: "primary"))
      cluster.alive.each(&.close)
      cluster.manifest.nodes.should be_empty
      started = Time.instant
      cluster.add
      cluster.settle
      # Nobody has to wait for a lease to run out.
      (Time.instant - started).should be < 700.milliseconds
      cluster.client(cluster.alive.first).call("get", ".", opts: options(consistency: "primary")).should eq expected
    end
  end

  it "keeps all writes when all nodes leave right after them" do
    10.times do |round|
      cluster = TestCluster.new(1 + round % 3) { |settings| settings.flush_interval = 5.seconds }
      begin
        client = cluster.client(cluster.servers[0])
        100.times { |i| client.set("k#{i}", i.to_i64, consistency: "eventual") }
        # What a node may only sign off once it is stored.
        client.call("shard.set_depth", "deep", 3_i64)
        if round.odd?
          cluster.servers.each(&.close)
        else
          done = Channel(Nil).new
          cluster.servers.each { |server| spawn { server.close; done.send(nil) } }
          cluster.servers.size.times { done.receive }
        end
        cluster.manifest.nodes.should be_empty
        cluster.add
        cluster.settle
        client = cluster.client(cluster.alive.first)
        100.times { |i| client.get("k#{i}", consistency: "primary").should eq i }
      ensure
        cluster.close
      end
    end
  end

  it "gives away all slots of a node that is drained" do
    with_cluster(2) do |cluster|
      writer = Writer.new(cluster, "x", "eventual")
      cluster.add
      cluster.settle
      leaving = cluster.servers[0]
      cluster.client(cluster.servers[1]).cluster_drain("n0")
      eventually(10.seconds) { cluster.node(leaving).drained? }
      leaving.abort
      sleep 100.milliseconds
      writer.stop
      writer.check(cluster)
      expect_raises(Tremula::ClientError, /no node/) { cluster.client(cluster.servers[1]).cluster_drain("n9") }
    end
  end

  it "replaces a primary that can't reach the object store" do
    with_cluster(3) do |cluster|
      path = "fenced"
      old = cluster.primary(path)
      client = cluster.client(old)
      client.set(path, 1_i64, consistency: "replicated")
      cluster.stores[old].unreachable = true

      client.set(path, 2_i64).should be_true
      node = cluster.node(old)
      slot = node.slots[node.engine.router.route(path).slot.not_nil!]
      eventually { !slot.writable? }
      others = cluster.servers.reject(old)
      eventually(10.seconds) { !cluster.manifest.nodes.has_key?(node.id) }
      cluster.client(others[0]).set(path, 3_i64, consistency: "replicated").should be_true

      former = node.id
      cluster.stores[old].unreachable = false
      cluster.settle
      # Its data was outdated, so it is a new node now.
      node.id.should_not eq former
      client.get(path, consistency: "primary").should eq 3
      cluster.check_copies
    end
  end

  it "survives an outage of the object store that everybody notices" do
    with_cluster(3) do |cluster|
      client = cluster.client(cluster.servers[0])
      50.times { |i| client.set("k#{i}", i.to_i64, consistency: "replicated") }
      ids = cluster.servers.map { |server| cluster.node(server).id }
      cluster.stores.each_value(&.unreachable = true)
      eventually { cluster.servers.none? { |server| cluster.node(server).leased? } }
      # Writes have to wait, but reads go on.
      50.times { |i| client.get("k#{i}").should eq i }
      sleep 1.second

      cluster.stores.each_value(&.unreachable = false)
      client.set("after", 1_i64, consistency: "durable").should be_true
      cluster.settle
      50.times { |i| client.get("k#{i}", consistency: "primary").should eq i }
      cluster.servers.map { |server| cluster.node(server).id }.should eq ids
    end
  end

  it "goes on without a replica that doesn't reply" do
    with_cluster(2, lease_ttl: 5.seconds) do |cluster|
      path = "lonely"
      primary = cluster.primary(path)
      client = cluster.client(primary)
      # Its lease is still good, so it remains a member.
      cluster.replica(path).abort
      eventually { client.set(path, 1_i64, consistency: "replicated") rescue true }
      client.set(path, 2_i64).should be_true
      client.set(path, 3_i64, consistency: "durable").should be_true
      # The object store stands in for it.
      client.set(path, 4_i64, consistency: "replicated").should be_true
      slot = cluster.node(primary).slots[cluster.node(primary).engine.router.route(path).slot.not_nil!]
      slot.stored.should eq slot.log.last_seq
      client.get(path).should eq 4
    end
  end

  it "doesn't lose track of slots when publishing seems to fail" do
    with_cluster(2) do |cluster|
      writer = Writer.new(cluster, "u", "replicated")
      rng = Random.new(5)
      cluster.stores.each_value do |store|
        store.after_create = ->(name : String) do
          raise ObjectStore::Error.new("connection lost") if name.starts_with?("manifest/") && rng.rand(3) > 0
        end
      end
      faulty = cluster.add
      cluster.settle
      faulty.close
      cluster.settle
      writer.stop
      writer.check(cluster)
      cluster.check_copies
    end
  end

  it "copies slots that are larger than a message" do
    with_cluster(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      40.times { |i| client.set("huge.part#{i}", Random.new(i).random_bytes(200_000)) }
      client.set("huge.count", 0_i64)
      writer = Writer.new(cluster, "h", "eventual", keys: 1)
      cluster.add
      200.times { client.incr("huge.count") }
      cluster.settle
      writer.stop
      cluster.check_copies
      cluster.servers[0].abort
      other = cluster.client(cluster.servers[1])
      other.get("huge.part39", consistency: "primary").should eq Random.new(39).random_bytes(200_000)
      other.get("huge.count", consistency: "primary").should eq 200
    end
  end

  it "loads slots from snapshots and the writes since" do
    with_cluster(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      client.set("sessions.a", 1_i64, ttl_ms: 3_600_000_i64)
      client.stream_add("log", "one")
      client.stream_group_create("log", "g", "0")
      client.stream_group_read("log", "g", "c")
      client.zset_add("board", "x", 1.5)
      client.hll_add("visitors", ["a", "b"] of Tremula::Value)
      client.save.should eq 16
      client.set("sessions.b", 2_i64, consistency: "durable")
      before = client.get(".")
      pending = client.call("stream.group.pending", "log", opts: options(group: "g"))
      ttl = client.pttl("sessions.a")
      cluster.servers[0].abort

      cluster.add
      cluster.settle
      client = cluster.client(cluster.servers[1])
      client.get(".").should eq before
      client.call("stream.group.pending", "log", opts: options(group: "g")).should eq pending
      client.pttl("sessions.a").should be <= ttl
      client.pttl("sessions.a").should be > ttl - 60_000
    end
  end

  it "keeps the object store tidy" do
    cluster = TestCluster.new(2, slots: 4) { |settings| settings.checkpoint_interval = 200.milliseconds }
    begin
      client = cluster.client(cluster.servers[0])
      100.times do |i|
        client.incr("k#{i % 10}", consistency: "replicated")
        sleep 10.milliseconds
      end
      eventually(10.seconds) do
        cluster.store.list("log/").size <= 2 && cluster.store.list("snap/").size == 4
      end
      cluster.store.list("leases/").size.should be < 80
      cluster.servers.each(&.abort)
      cluster.add
      cluster.settle
      cluster.client(cluster.servers[2]).get("k3", consistency: "primary").should eq 10
    ensure
      cluster.close
    end
  end

  it "keeps trying to join while the object store is away" do
    with_cluster(2) do |cluster|
      store = ->(name : String) { raise ObjectStore::Error.new("away") if name.starts_with?("leases/n2") }
      stopped = true
      cluster.on_add = ->(faulty : FaultyStore) { faulty.before_create = ->(name : String) { store.call(name) if stopped } }
      server = cluster.add
      sleep 300.milliseconds
      cluster.node(server).ready?.should be_false
      stopped = false
      cluster.settle
      cluster.node(server).ready?.should be_true
    end
  end

  it "has writes wait rather than using up the memory or dropping them while the object store is down" do
    cluster = TestCluster.new(2, slots: 2, lease_ttl: 20.seconds) { |settings| settings.max_log_bytes = 300_000_i64 }
    begin
      cluster.stores.each_value do |store|
        store.before_create = ->(name : String) do
          raise ObjectStore::Error.new("disk full") if name.starts_with?("log/") || name.starts_with?("snap/")
        end
      end
      client = cluster.client(cluster.servers[0])
      requests = Array.new(1000) { |i| Tremula::Wire::Request.new("list.push", "k#{i % 10}", ["x" * 1000] of Tremula::Value) }
      done = Channel(Nil).new
      spawn do
        client.pipeline(requests)
        done.send(nil)
      end
      nodes = cluster.servers.map { |server| cluster.node(server) }
      eventually { nodes.sum(&.held_writes) > 0 }
      sleep 200.milliseconds
      nodes.each do |node|
        # Each may have a bit more than allowed, but what isn't stored is all there.
        node.slots.sum(&.log.bytes).should be < 400_000
        node.slots.each { |slot| slot.log.start_seq.should be <= slot.settled }
      end
      # Reads don't wait for that.
      client2 = cluster.client(cluster.servers[1])
      Array.new(10) { |i| client2.get("k#{i}", consistency: "primary").as?(Array(Tremula::Value)).try(&.size) || 0 }.sum.should be > 0
      cluster.stores.each_value(&.before_create = nil)
      select
      when done.receive
      when timeout(10.seconds)
        fail("The writes should go on. #{nodes.map { |node| {node.held_writes, node.@log_budget.used, node.slots.map { |slot| {slot.role, slot.log.start_seq, slot.settled, slot.stored, slot.committed, slot.log.last_seq} }} }}")
      end
      10.times { |i| client.get("k#{i}", consistency: "primary").as(Array(Tremula::Value)).size.should eq 100 }
      eventually { nodes.all? { |node| node.slots.sum(&.log.bytes) <= 300_000 } }
      client.set("last", 1_i64, consistency: "durable").should be_true
      cluster.servers.each(&.abort)
    ensure
      cluster.close
    end
  end
end
