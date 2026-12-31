require "./cluster_helper"

private def with_server(**options, &)
  server = Tremula::Server.new(**options, port: 0, workers: 4)
  spawn server.start
  begin
    yield server, server.port.not_nil!
  ensure
    server.close
  end
end

private def connect(port : Int32) : Tremula::Client
  Tremula::Client.new("127.0.0.1", port)
end

describe Tremula::Security::RateLimiter do
  it "allows bursts, and counts large requests several times" do
    allowance = Tremula::Security::RateLimiter.new(10).for("a")
    now = Time.instant + 10.seconds
    waits = Array.new(12) { allowance.take(1, now) }
    waits[0...10].each(&.should(be_close(Time::Span.zero, 1.millisecond)))
    waits[10].should be_close(100.milliseconds, 1.millisecond)
    waits[11].should be_close(200.milliseconds, 1.millisecond)
    allowance.take(1, now + 10.seconds).should eq Time::Span.zero
    allowance.take(16 * 1024 * 30, now + 10.seconds).should be_close(2.2.seconds, 1.millisecond)
  end

  it "forgets clients that are gone" do
    limiter = Tremula::Security::RateLimiter.new(1_000_000)
    first = limiter.for("0")
    limiter.for("0").should be first
    10_000.times { |i| limiter.for(i.to_s) }
    limiter.for("0").should_not be first
  end

  it "retains an active connection's allowance even while idle" do
    limiter = Tremula::Security::RateLimiter.new(1_000_000)
    held = limiter.acquire("active")
    begin
      10_000.times { |i| limiter.for("other-#{i}") }
      limiter.for("active").should be held
    ensure
      held.release
    end
  end
end

# Fails to evict anything for the first few times.
private class Hesitant < Tremula::Engine::Evictor
  def initialize(@evictor : Tremula::Engine::Evictor, @failures : Int32)
  end

  def evictable?(shard : Tremula::Shard) : Bool
    return @evictor.evictable?(shard) if @failures <= 0
    @failures -= 1
    false
  end

  def evict(shard : Tremula::Shard, path : Tremula::Shard::Path) : Bool
    @evictor.evict(shard, path)
  end
end

describe Tremula::ProcessMemory do
  it "gives freed memory back" do
    # The C library only returns what is at the end by itself.
    blocks = Array.new(50_000) { LibC.malloc(4000).as(UInt8*).tap(&.clear(4000)) }
    blocks.each_with_index { |block, i| LibC.free(block.as(Void*)) if i % 1000 != 999 }
    before = Tremula::ProcessMemory.used
    Tremula::ProcessMemory.release
    if before && (after = Tremula::ProcessMemory.used)
      after.should be < before - (100 << 20)
    end
    blocks.each_with_index { |block, i| LibC.free(block.as(Void*)) if i % 1000 == 999 }
  end

  it "collects garbage once there can be too much" do
    GC.collect
    Tremula::ProcessMemory.tidy(16_i64 << 20).should be_false
    # The collector may be faster if there is little else on the heap.
    before = GC.prof_stats.gc_no
    20.times { Bytes.new(1 << 20) }
    (Tremula::ProcessMemory.tidy(16_i64 << 20) || GC.prof_stats.gc_no > before).should be_true
    Tremula::ProcessMemory.tidy(16_i64 << 20).should be_false
    Tremula::ProcessMemory.allowance(3_i64 << 30).should eq 1_i64 << 30
    Tremula::ProcessMemory.allowance(1_i64).should eq 64_i64 << 20
  end

  it "reads what the system says" do
    directory = File.tempname("memory")
    Dir.mkdir_p(File.join(directory, "memory"))
    begin
      status = File.join(directory, "status")
      Tremula::ProcessMemory.used(status).should be_nil
      File.write(status, "Name:\ttremula\nVmRSS:\t  300 kB\nRssAnon:\t     200 kB\n")
      Tremula::ProcessMemory.used(status).should eq 200 * 1024
      Tremula::ProcessMemory.limit(directory).should be_nil
      File.write(File.join(directory, "memory", "memory.limit_in_bytes"), "9223372036854771712\n")
      Tremula::ProcessMemory.limit(directory).should be_nil
      File.write(File.join(directory, "memory.max"), "max\n")
      Tremula::ProcessMemory.limit(directory).should be_nil
      File.write(File.join(directory, "memory.max"), "1073741824\n")
      Tremula::ProcessMemory.limit(directory).should eq 1_i64 << 30
    ensure
      FileUtils.rm_r(directory)
    end
  end
end

describe "Limits" do
  it "let a client wait that asks for too much, and nobody else" do
    auth = Tremula::Security::AuthManager.new
    auth.add_rule_spec("greedy:a:*=rw")
    auth.add_rule_spec("modest:b:*=rw")
    with_server(auth: auth, max_requests_per_second: 200) do |server, port|
      # Several connections don't help.
      greedy = Array.new(2) { connect(port).tap(&.auth("greedy")) }
      modest = connect(port).tap(&.auth("modest"))
      started = Time.instant
      done = Channel(Nil).new
      greedy.each { |client| spawn { 150.times { client.incr("n") }; done.send(nil) } }
      50.times do
        single = Time.instant
        modest.get("n")
        (Time.instant - single).should be < 300.milliseconds
        sleep 2.milliseconds
      end
      2.times { done.receive }
      # 300 requests, of which 200 are for free.
      (Time.instant - started).should be_close(0.5.seconds, 0.3.seconds)
      modest.get("n").should eq 300
      server.metrics.throttled.value.should be > 0
      (greedy + [modest]).each(&.close)
    end
  end

  it "reject requests that are too large, but keep the connection" do
    with_server(max_request_bytes: 10_000) do |server, port|
      client = connect(port)
      client.set("k", "x" * 9_000)
      expect_raises(Tremula::ClientError, /TOOBIG.*up to 10000/) { client.set("k", "x" * 1_000_000) }
      client.get("k").as(String).size.should eq 9_000
      server.metrics.errors["TOOBIG"].should eq 1
      client.close
    end
  end

  it "refuse clients beyond the maximum with a reason" do
    with_server(max_connections: 2) do |server, port|
      clients = Array.new(2) { connect(port).tap(&.ping) }
      surplus = connect(port)
      expect_raises(Tremula::ClientError, /BUSY/) { surplus.ping }
      eventually { surplus.closed? }
      server.metrics.refused.value.should eq 1
      clients[0].close
      eventually { server.connection_count == 1 }
      connect(port).ping
      clients[1].ping
    end
  end

  it "always let other nodes in" do
    cluster = TestCluster.new
    begin
      cluster.max_connections = 2
      2.times { cluster.add }
      cluster.settle
      crowd = cluster.servers.flat_map { |server| Array.new(2) { connect(server.port.not_nil!).tap(&.ping) } }
      expect_raises(Tremula::ClientError | IO::Error) { connect(cluster.servers[0].port.not_nil!).ping }
      # Another node can join, and take over.
      cluster.add
      cluster.settle
      cluster.servers[1].abort
      crowd[0].set("k", 1_i64, consistency: "durable")
      crowd.each(&.close)
    ensure
      cluster.close
    end
  end

  it "keep up with one key that everybody uses" do
    with_cluster(3) do |cluster|
      clients = cluster.servers.flat_map { |server| Array.new(8) { connect(server.port.not_nil!) } }
      done = Channel(Exception?).new
      clients.each do |client|
        spawn do
          40.times do |i|
            client.incr("hot", consistency: i % 2 == 0 ? "durable" : "eventual")
            client.get("hot").as(Int64).should be > 0
          end
          done.send(nil)
        rescue ex
          done.send(ex)
        end
      end
      clients.size.times { done.receive.try { |ex| raise ex } }
      clients[0].get("hot", consistency: "primary").should eq 40 * clients.size
      cluster.check_copies
      clients.each(&.close)
    end
  end

  it "carry very large values through replication, failover, and the object store" do
    with_cluster(3) do |cluster|
      large = Random.new(1).random_bytes(20 * 1024 * 1024)
      client = cluster.client(cluster.servers[0])
      client.set("large", large, consistency: "durable")
      node = cluster.node(cluster.servers[0])
      slot = node.engine.router.route("large").slot.not_nil!
      primary = cluster.servers.find! { |server| cluster.node(server).slots[slot].role.primary? }
      primary.abort
      alive = cluster.alive.first
      cluster.client(alive).get("large", consistency: "primary").should eq large
      # The one that joins gets it, too.
      cluster.add
      cluster.settle
      cluster.check_copies
      # Too much for one frame, though each part fits.
      parts = Bytes.new(40 * 1024 * 1024)
      # They take a while, in which another node may take over. That must not lose them.
      2.times { |i| cluster.client(alive).set("both.p#{i}", parts, consistency: "replicated") }
      expect_raises(Tremula::ClientError, /TOOBIG/) { cluster.client(alive).get("both", consistency: "primary") }
      cluster.client(alive).get("both.p1", consistency: "primary").as(Bytes).size.should eq parts.size
    end
  end

  # The memory of the second node is full of what the first one is the primary of.
  it "accept writes to a node that could only evict copies" do
    cluster = TestCluster.new(slots: 2)
    begin
      cluster.max_memory = 2_i64 * 1024 * 1024
      cluster.eviction = Tremula::EvictionPolicy::AllKeysLRU
      2.times { cluster.add }
      cluster.settle
      client = cluster.client(cluster.servers[0])
      router = cluster.node(cluster.servers[0]).engine.router
      busy, quiet = Array.new(2_000) { |i| "k#{i}" }.partition { |key| router.route(key).slot == 0 }
      value = "x" * 10_000
      busy.first(500).each { |key| client.set(key, value) }
      quiet = quiet.first(40)
      quiet.each { |key| client.set(key, value) }
      # They aren't the ones that have to go, either.
      quiet.count { |key| client.get(key) == value }.should be > 30
      cluster.alive.each do |server|
        eventually { cluster.node(server).engine.total_used_bytes <= cluster.max_memory * 11 // 10 }
      end
      cluster.check_copies
    ensure
      cluster.close
    end
  end

  # The first node can't evict anything of what the second one has copies of.
  it "accept writes to a node that nobody can make room for" do
    cluster = TestCluster.new(slots: 2)
    begin
      cluster.max_memory = 1024_i64 * 1024
      cluster.eviction = Tremula::EvictionPolicy::VolatileTTL
      2.times { cluster.add }
      cluster.settle
      client = cluster.client(cluster.servers[0])
      router = cluster.node(cluster.servers[0]).engine.router
      busy, quiet = Array.new(1_000) { |i| "k#{i}" }.partition { |key| router.route(key).slot == 0 }
      value = "x" * 10_000
      busy.first(85).each { |key| client.set(key, value) }
      started = Time.instant
      quiet.first(60).each { |key| client.set(key, value, ttl_ms: 3_600_000_i64).should be_true }
      (Time.instant - started).should be < 20.seconds
      busy.first(85).all? { |key| client.exists?(key) }.should be_true
    ensure
      cluster.close
    end
  end

  # As if the node weren't certain for a moment whether it is still the primary.
  it "accept writes when nothing could be evicted for a moment, but not when there is nothing to evict" do
    cluster = TestCluster.new(slots: 2)
    begin
      cluster.max_memory = 1024_i64 * 1024
      cluster.eviction = Tremula::EvictionPolicy::VolatileTTL
      cluster.add
      cluster.settle
      client = cluster.client(cluster.servers[0])
      value = "x" * 10_000
      200.times { |i| client.set("k#{i}", value, ttl_ms: 3_600_000_i64) }
      engine = cluster.node(cluster.servers[0]).engine
      engine.evictor = Hesitant.new(engine.evictor.not_nil!, 5)
      20.times { |i| client.set("later#{i}", value, ttl_ms: 3_600_000_i64).should be_true }
      # These have no expiry, so that policy keeps them.
      expect_raises(Tremula::ClientError, /OOM/) { 200.times { |i| client.set("stays#{i}", value) } }
    ensure
      cluster.close
    end
  end

  it "keep the memory within bounds, on all nodes" do
    cluster = TestCluster.new
    begin
      cluster.max_memory = 4_i64 * 1024 * 1024
      cluster.eviction = Tremula::EvictionPolicy::AllKeysLRU
      3.times { cluster.add }
      cluster.settle
      client = cluster.client(cluster.servers[0])
      value = "x" * 2_000
      15_000.times { |i| client.set("k#{i}", value, consistency: "eventual") }
      cluster.alive.each do |server|
        eventually { cluster.node(server).engine.total_used_bytes <= cluster.max_memory * 11 // 10 }
      end
      cluster.alive.sum(&.engine.evicted).should be > 1_000
      client.get("k14999").should eq value
      cluster.check_copies
      # The log of writes doesn't pile up either.
      eventually { cluster.alive.all? { |server| cluster.node(server).slots.sum(0_i64, &.log.bytes) < 40 * 1024 * 1024 } }
    ensure
      cluster.close
    end
  end
end
