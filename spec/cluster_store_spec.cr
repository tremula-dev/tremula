require "./network_helper"

# A cluster with the usual settings for what writes wait for.
private def with_defaults(size : Int32, store_timeout : Time::Span = 500.milliseconds, **options, & : SplitCluster ->) : Nil
  defaults = Tremula::Cluster::Settings.new
  cluster = SplitCluster.new(size, **options) do |settings|
    settings.write_consistency = defaults.write_consistency
    settings.store_timeout = store_timeout
    settings.write_timeout = 3.seconds
  end
  begin
    yield cluster
  ensure
    cluster.close
  end
end

private def value_of(client : Tremula::Client, path : String) : Tremula::Value
  client.get(path, consistency: "primary")
end

# Runs the block in another fiber, and returns what will have its result.
private def future(&block : -> Tremula::Value) : Channel(Tremula::Value | Exception)
  done = Channel(Tremula::Value | Exception).new(1)
  spawn do
    done.send(block.call)
  rescue ex
    done.send(ex)
  end
  done
end

# Clients at all nodes that push numbers to lists. Remembers which were confirmed.
private class Writers
  KEYS = (0...16).map { |i| "k#{i}" }
  getter confirmed = Hash(String, Set(Int64)).new { |hash, key| hash[key] = Set(Int64).new }
  @number = Atomic(Int64).new(0_i64)
  @mutex = Mutex.new
  @stopped = false
  @done = Channel(Exception?).new
  @running = 0

  def initialize(cluster : TestCluster)
    cluster.servers.each do |server|
      client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
      # Enough for some to be on their way to the same slot together.
      12.times { spawn { @done.send(run(client)) } }
      @running += 12
    end
  end

  private def run(client : Tremula::Client) : Exception?
    until @stopped
      key, number = KEYS.sample, @number.add(1)
      begin
        client.call("list.push", key, [number] of Tremula::Value)
        @mutex.synchronize { @confirmed[key] << number }
      rescue ex : Tremula::ClientError
        return ex unless ex.code.in?("NOSTORE", "TIMEOUT")
        sleep 5.milliseconds
      end
    end
  rescue ex
    ex
  end

  def stop : Nil
    @stopped = true
    @running.times { @done.receive.try { |ex| raise ex } }
  end

  # Writes that failed may be there, too, but none more than once.
  def check(cluster : TestCluster) : Nil
    client = cluster.client(cluster.alive[0])
    KEYS.each do |key|
      list = (value_of(client, key).as?(Array(Tremula::Value)) || [] of Tremula::Value).map(&.as(Int64))
      list.size.should eq list.to_set.size
      (@confirmed[key] - list.to_set).should be_empty
    end
    @confirmed.sum { |_, numbers| numbers.size }.should be > 20
  end
end

private def took(& : ->) : Time::Span
  started = Time.instant
  yield
  Time.instant - started
end

describe "The object store" do
  it "has every write before the client gets the answer" do
    {1, 3}.each do |size|
      with_defaults(size, lease_ttl: 1.second) do |cluster|
        client = cluster.client(cluster.servers[0])
        30.times { |i| client.set("k#{i}", i.to_i64) }
        client.set("many", Hash(String, Tremula::Value){"a" => 1_i64})
        cluster.servers.each(&.abort)
        cluster.add
        cluster.settle
        client = cluster.client(cluster.alive.first)
        30.times { |i| value_of(client, "k#{i}").should eq i }
        value_of(client, "many.a").should eq 1
      end
    end
  end

  it "makes writes fail when it is gone, but not those that don't need it" do
    with_defaults(2, lease_ttl: 20.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      client.set("a", 1_i64)
      cluster.without_store do
        took { expect_raises(Tremula::ClientError, /NOSTORE.*may still take effect/) { client.incr("a") } }.should be < 2.5.seconds
        # Each node finds out by itself.
        eventually { cluster.servers.all? { |server| cluster.node(server).control.outage >= 500 } }
        # From then on, nobody has to wait to find out.
        20.times do |i|
          took { expect_raises(Tremula::ClientError, /NOSTORE/) { client.incr("b#{i}") } }.should be < 1.second
        end
        20.times { |i| client.get("b#{i}").should be_nil }
        expect_raises(Tremula::ClientError, /NOSTORE/) { client.del("nothing") }
        expect_raises(Tremula::ClientError, /NOSTORE/) { client.call("flush") }
        client.incr("a", consistency: "replicated").should eq 3
        client.incr("a", consistency: "eventual").should eq 4
        client.get("a").should eq 4
      end
      eventually { (client.incr("a") rescue nil) == 5 }
    end
  end

  it "makes writes fail that have nowhere to go" do
    with_defaults(2, lease_ttl: 20.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      path = (0..).each.map { |i| "k#{i}" }.find! { |name| cluster.primary(name) == cluster.servers[1] }
      cluster.without_store do
        cluster.servers[1].abort
        {"durable", "replicated", "eventual"}.each do |consistency|
          took { expect_raises(Tremula::ClientError, /NOSTORE/) { client.incr(path, consistency: consistency) } }.should be < 2.5.seconds
        end
      end
      eventually { (client.incr(path) rescue nil) == 1 }
    end
  end

  it "decides who goes on when most nodes are gone" do
    {2, 3}.each do |copies|
      with_defaults(3, replication_factor: copies, lease_ttl: 20.seconds) do |cluster|
        client = cluster.client(cluster.servers[0])
        40.times { |i| client.incr("k#{i}") }
        cluster.servers[1..].each(&.abort)
        # With two copies, some slots have to be loaded from there.
        took { 40.times { |i| client.incr("k#{i}").should eq 2 } }.should be < 3.seconds
      end
    end
  end

  it "lets a node go on that had voted for something when all others failed" do
    with_defaults(3, lease_ttl: 20.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      40.times { |i| client.incr("k#{i}") }
      node = cluster.node(cluster.servers[0])
      cluster.servers[1..].each(&.abort)
      # Something that no majority can agree on any more.
      node.@council.@mutex.synchronize do
        node.@council.@vote.turn_to(node.manifest.epoch + 1)
        node.@council.@vote.shun([node.manifest.nodes.keys.find! { |id| id != node.id }])
      end
      took { 40.times { |i| client.incr("k#{i}").should eq 2 } }.should be < 3.seconds
    end
  end

  it "lets a node go on that had just been replaced when all others failed" do
    with_defaults(3, lease_ttl: 20.seconds) do |cluster|
      a, b, c = cluster.servers
      40.times { |i| cluster.client(b).incr("k#{i}") }
      cluster.split([a], [b, c])
      eventually(10.seconds) { cluster.manifest.nodes[cluster.node(a).id].suspended }
      {b, c}.each(&.abort)
      cluster.heal
      eventually(10.seconds) { (cluster.client(a).incr("k0") rescue 0) > 0 }
      (1...40).each { |i| cluster.client(a).incr("k#{i}").should eq 2 }
    end
  end

  it "doesn't let a node that is cut off disturb the others" do
    {2, 3}.each do |size|
      with_defaults(size, lease_ttl: 20.seconds) do |cluster|
        a, others = cluster.servers[0], cluster.servers[1..]
        cluster.split([a], others)
        # With two, either can win.
        winners = nil
        eventually(10.seconds) { !!(winners = [[a], others].find { |side| cluster.manifest.voters.sort == side.map { |server| cluster.node(server).id }.sort! }) }
        winner = winners.not_nil!.first
        waits = (0...150).map { |i| sleep 20.milliseconds; took { cluster.client(winner).set("k#{i}", 1_i64) } }
        waits.max.should be < 2.seconds
        cluster.manifest.slots.all? { |slot| slot.primary.in?(winners.not_nil!.map { |server| cluster.node(server).id }) }.should be_true
        cluster.heal
        cluster.settle
        cluster.check_copies
      end
    end
  end

  it "decides against a majority that can't reach it" do
    with_defaults(3, lease_ttl: 20.seconds) do |cluster|
      a, b, c = cluster.servers
      keys = (0...20).map { |i| "k#{i}" }
      keys.each { |key| cluster.client(a).incr("#{key}.n") }
      {b, c}.each { |server| cluster.stores[server].unreachable = true }
      cluster.split([a], [b, c])
      # This side can't promise anything any more.
      keys.each { |key| expect_raises(Tremula::ClientError, /NOSTORE|TIMEOUT/) { cluster.client(b).set("#{key}.lost", 1_i64) } if cluster.primary(key) != a }
      keys.each do |key|
        eventually(10.seconds) { (cluster.client(a).set("#{key}.x", 1_i64) rescue false) }
        cluster.client(a).incr("#{key}.n").should eq 2
      end
      {b, c}.each { |server| cluster.stores[server].unreachable = false }
      cluster.heal
      cluster.settle
      keys.each { |key| value_of(cluster.client(b), "#{key}.n").should eq 2 }
      cluster.check_copies
    end
  end

  it "accepts nothing from a node that doesn't know yet that others have taken over" do
    # It doesn't give up before it has tried.
    with_defaults(3, store_timeout: 1.minute, lease_ttl: 20.seconds) do |cluster|
      primary, replica = cluster.primary("k"), cluster.replica("k")
      other = (cluster.servers - [primary, replica]).first
      former = cluster.client(primary)
      former.incr("k")
      {primary, replica}.each { |server| cluster.stores[server].unreachable = true }
      cluster.split([other], [primary, replica])
      eventually(10.seconds) { (cluster.client(other).incr("k") rescue nil) == 2 }

      # Now they can store writes again, but not find out about this.
      {primary, replica}.each { |server| cluster.stores[server].writable = "log/" }
      node = cluster.node(primary)
      node.slots.any? { |slot| slot.role.primary? && slot.writable? }.should be_true
      2.times do
        expect_raises(Tremula::ClientError, /TIMEOUT/) { former.incr("k") }
      end
      value_of(cluster.client(other), "k").should eq 2
    end
  end

  # More of them can find what is rare: STORE_SEEDS=200
  (ENV["STORE_SEEDS"]?.try(&.to_i) || 6).times do |seed|
    it "has all that was confirmed, whatever breaks (#{seed})" do
      rng = Random.new(seed)
      with_defaults(rng.rand(2..5), lease_ttl: rng.next_bool ? 1.5.seconds : 20.seconds) do |cluster|
        writers = Writers.new(cluster)
        10.times do
          sleep rng.rand(50..900).milliseconds
          case rng.rand(6)
          when 0
            cluster.heal
            cluster.stores.each_value(&.unreachable = false)
          when 1, 2
            nodes = cluster.servers.shuffle(rng)
            size = rng.rand(1...nodes.size)
            cluster.split(nodes[...size], nodes[size..])
            # Whoever can't reach the object store has to stop, even if that is the larger part.
            nodes[size..].each { |server| cluster.stores[server].unreachable = true } if rng.next_bool
          when 3
            a, b = cluster.servers.sample(2, rng)
            cluster.cut(a, b)
          else
            store = cluster.stores[cluster.servers.sample(rng)]
            store.unreachable = !store.unreachable?
          end
        end
        cluster.stores.each_value(&.unreachable = false)
        cluster.heal
        sleep 300.milliseconds
        writers.stop
        cluster.settle
        writers.check(cluster)
        cluster.check_copies
      end
    end
  end

  it "doesn't let clients wait forever on the wrong side of a split" do
    with_defaults(3, lease_ttl: 20.seconds) do |cluster|
      a, b, c = cluster.servers
      cluster.split([a, b], [c])
      sleep 500.milliseconds
      took { expect_raises(Tremula::ClientError, /TIMEOUT/) { cluster.client(c).set("k", 1_i64) } }.should be < 6.seconds
      cluster.client(a).set("k", 2_i64).should be_true
    end
  end
end

describe Tremula::Storage::ObjectStorage do
  it "knows how long it has been out of reach" do
    faulty = FaultyStore.new(ObjectStore::MemoryObjectStore.new)
    storage = Tremula::Storage::ObjectStorage.new(faulty)
    storage.outage.should eq Time::Span.zero
    storage.create("a", Bytes[1])
    sleep 30.milliseconds
    # Nobody has tried, so nobody knows.
    storage.outage.should eq Time::Span.zero

    faulty.unreachable = true
    expect_raises(ObjectStore::Error) { storage.get?("a") }
    sleep 30.milliseconds
    storage.outage.should be >= 30.milliseconds
    faulty.unreachable = false
    storage.get?("b").should be_nil
    storage.outage.should eq Time::Span.zero

    # Something that hangs is as bad as an error, but not if other requests work.
    faulty.delay = 200.milliseconds
    done = Channel(Nil).new
    spawn { storage.list(""); done.send(nil) }
    sleep 60.milliseconds
    storage.outage.should be >= 50.milliseconds
    faulty.delay = nil
    storage.get?("a")
    storage.outage.should be < 50.milliseconds
    done.receive
    storage.outage.should eq Time::Span.zero

    # A large upload gets transfer allowance and doesn't immediately look like an outage.
    large = Bytes.new(1024 * 1024) # 1 MiB -> 500ms allowance at 2 MiB/s
    faulty.delay = 250.milliseconds
    upload = Channel(Nil).new
    spawn { storage.create("big", large); upload.send(nil) }
    sleep 100.milliseconds
    storage.outage.should eq Time::Span.zero
    upload.receive
    faulty.delay = nil
    storage.outage.should eq Time::Span.zero
  end

  it "does not fail over a healthy node during a slow snapshot upload" do
    with_defaults(3, store_timeout: 600.milliseconds, lease_ttl: 10.seconds) do |cluster|
      target = cluster.servers[0]
      client = cluster.client(target)
      client.set("k", "value", consistency: "durable")
      failovers_before = cluster.servers.sum { |s| cluster.node(s).control.failovers.value }

      # Stall only snapshot creation on target for 1.5s (> max_outage of 300ms), while reads remain fast.
      cluster.stores[target].before_create = ->(path : String) do
        sleep 1.5.seconds if path.starts_with?("snap/")
        nil
      end
      client.save
      cluster.stores[target].before_create = nil

      cluster.manifest.nodes.each_value.none?(&.suspended).should be_true
      cluster.servers.sum { |s| cluster.node(s).control.failovers.value }.should eq failovers_before
    end
  end
end

describe "Writes that a client sends without waiting for the replies" do
  request = ->(op : String, path : String, value : Tremula::Value) { Tremula::Wire::Request.new(op, path, value) }

  it "share uploads, even if another node is the primary" do
    with_defaults(3, lease_ttl: 20.seconds) do |cluster|
      other = cluster.servers.find! { |server| server != cluster.primary("k") }
      cluster.stores.each_value(&.delay = 50.milliseconds)
      pushes = (0_i64...200_i64).map { |i| request.call("list.push", "k", [i] of Tremula::Value) }
      # One after the other, it would take 10 seconds.
      took { cluster.client(other).pipeline(pushes).should eq (1..200).to_a }.should be < 2.seconds
      value_of(cluster.client(other), "k").should eq (0...200).to_a
    end
  end

  it "keep their order when the primary fails" do
    with_defaults(3, lease_ttl: 20.seconds) do |cluster|
      primary = cluster.primary("k")
      other = cluster.servers.find! { |server| server != primary }
      cluster.stores.each_value(&.delay = 10.milliseconds)
      requests = (0_i64...600_i64).flat_map do |i|
        # The second one changes nothing, so it leaves no trace.
        [request.call("list.push", "k.list", [i] of Tremula::Value), request.call("del", "k.last", nil), request.call("set", "k.last", i)]
      end
      results = Channel(Array(Tremula::Value) | Exception).new(1)
      spawn do
        results.send(cluster.client(other).pipeline(requests))
      rescue ex
        results.send(ex)
      end
      eventually { value_of(cluster.client(other), "k.last").as?(Int64).try(&.> 50) || false }
      primary.abort
      results.receive.as(Array(Tremula::Value)).each_slice(3).with_index do |(pushed, _, set), i|
        {pushed, set}.should eq({i + 1, true})
      end
      value_of(cluster.client(other), "k").should eq({"list" => (0...600).to_a, "last" => 599})
    end
  end

  it "can have different results" do
    with_defaults(3) do |cluster|
      other = cluster.servers.find! { |server| server != cluster.primary("k") }
      requests = [
        request.call("set", "k.a", "text"), request.call("incr", "k.a", nil), request.call("set", "k.b", 1_i64),
        request.call("get", "k.b", nil), request.call("incr", "k.b", nil), request.call("get", "k.b", nil),
      ]
      client = cluster.client(other)
      results = requests.map { |single| future { client.call(single.op, single.path, single.value) } }.map(&.receive)
      results[1].should be_a(Tremula::ClientError)
      results.values_at(0, 2, 3, 4, 5).should eq({true, true, 1, 2, 2})
    end
  end

  it "aren't carried out after one that would be repeated" do
    with_defaults(3) do |cluster|
      primary = cluster.primary("k")
      node = cluster.node(cluster.servers.find! { |server| server != primary })
      peer = node.@peers.get(node.manifest.nodes[cluster.node(primary).id])
      slot = node.engine.router.route("k").slot.not_nil!
      writes = [request.call("set", "k.a", 1_i64), request.call("del", "k.b", nil), request.call("set", "k.b", 2_i64)]
      value = writes.map_with_index { |write, i| [write.to_value, ["me", i.to_i64, 0_i64] of Tremula::Value] of Tremula::Value }
      send = ->(rest : Array(Array(Tremula::Value)), id : Int32) do
        peer.call("cluster.write", value: rest.map(&.as(Tremula::Value)), opts: options(slot: id.to_i64, consistency: "durable"), forwarded: true)
      end
      # The reply to this may get lost. Then, the same is sent again.
      2.times { send.call(value, slot).should eq [[true, true], [true, 0]] }
      value_of(cluster.client(primary), "k").should eq({"a" => 1})
      send.call(value[2..], slot).should eq [[true, true]]
      value_of(cluster.client(primary), "k").should eq({"a" => 1, "b" => 2})

      expect_raises(Tremula::ClientError, /BADREQUEST There is no slot 16/) { send.call(value, 16) }
      expect_raises(Tremula::ClientError, /TRYAGAIN/) { send.call(value, (slot + 1) % 16) }
      expect_raises(Tremula::ClientError, /BADREQUEST get is not a write/) do
        send.call([[request.call("get", "k.a", nil).to_value, value[0][1]] of Tremula::Value], slot)
      end
      expect_raises(Tremula::ClientError, /NOPERM/) do
        cluster.client(primary).call("cluster.write", value: value.map(&.as(Tremula::Value)), opts: options(slot: slot.to_i64, consistency: "durable"))
      end
    end
  end
end
