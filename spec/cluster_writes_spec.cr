require "./cluster_helper"

private alias Request = Tremula::Wire::Request

private def write_id(number : Int, oldest : Int = number, session : String = "me") : Tremula::Value
  [session, number.to_i64, oldest.to_i64] of Tremula::Value
end

# Runs the block in another fiber, and returns what will have its result.
private def in_background(&block : -> Tremula::Value) : Channel(Tremula::Value | Exception)
  done = Channel(Tremula::Value | Exception).new(1)
  spawn do
    done.send(block.call)
  rescue ex
    done.send(ex)
  end
  done
end

private def nothing_yet(done : Channel, span : Time::Span) : Nil
  select
  when result = done.receive
    fail("There is a result already: #{result.inspect}")
  when timeout(span)
  end
end

private def cluster_client(cluster : TestCluster) : Tremula::ClusterClient
  Tremula::ClusterClient.new(cluster.alive.map { |server| {"127.0.0.1", server.port.not_nil!} })
end

# Counts with several fibers until told to stop. Every write has to succeed.
private class Counter
  getter counts = Hash(String, Int64).new(0_i64)
  getter errors = Array(String).new
  @stopped = Atomic(Bool).new(false)
  @results = Channel({Hash(String, Int64), Array(String)}).new

  def initialize(@fibers : Int32 = 4, &@incr : String -> Tremula::Value)
    @fibers.times { |i| spawn run(i) }
  end

  private def run(number : Int32) : Nil
    rng = Random.new
    mine = Hash(String, Int64).new(0_i64)
    failed = Array(String).new
    until @stopped.get
      key = "c#{number}-#{rng.rand(10)}"
      begin
        result = @incr.call(key)
        mine[key] += 1
        failed << "#{key} is #{result}, not #{mine[key]}" unless result == mine[key]
      rescue ex
        failed << ex.inspect
      end
      break unless failed.empty?
    end
    @results.send({mine, failed})
  end

  def stop : Nil
    @stopped.set(true)
    @fibers.times do
      mine, failed = @results.receive
      @counts.merge!(mine)
      @errors.concat(failed)
    end
  end
end

private class ClientProbe < Tremula::ClusterClient
  def avoid(id : String) : Nil
    record_failure(id)
  end

  def groups(requests : Array(Tremula::Wire::Request))
    snap = @snapshot.get(:acquire)
    slots = Array(Int32?).new(requests.size) { |i| slot_of(requests[i], snap.router) }
    by_target(snap, requests, slots, (0...requests.size).to_a)
  end
end

describe "Writes in a cluster" do
  it "waits for the next primary, and applies each write exactly once" do
    with_cluster(3) do |cluster|
      # This one stays, so clients that only know it notice nothing.
      client = cluster.client(cluster.servers[0])
      through_one = Counter.new { |key| client.incr("one#{key}") }
      smart = cluster_client(cluster)
      through_all = Counter.new { |key| smart.incr("all#{key}") }
      3.times do
        sleep 150.milliseconds
        cluster.alive[1..].sample.abort
        cluster.add
        cluster.settle
      end
      {through_one, through_all}.each(&.stop)
      through_one.errors.should be_empty
      through_all.errors.should be_empty
      through_one.counts.sum { |_, count| count }.should be > 100
      through_one.counts.each { |key, count| client.get("one#{key}", consistency: "primary").should eq count }
      through_all.counts.each { |key, count| client.get("all#{key}", consistency: "primary").should eq count }
      cluster.check_copies
      smart.close
    end
  end

  it "applies writes exactly once when connections between nodes break" do
    with_cluster(3) do |cluster|
      client = cluster.client(cluster.servers[0])
      counter = Counter.new(8) { |key| client.incr(key) }
      node = cluster.node(cluster.servers[0])
      40.times do
        sleep 15.milliseconds
        node.manifest.nodes.each_value { |peer| node.peers.get(peer).close unless peer.id == node.id }
      end
      counter.stop
      counter.errors.should be_empty
      counter.counts.each { |key, count| client.get(key, consistency: "primary").should eq count }
    end
  end

  it "keeps the order of the requests of a connection" do
    with_cluster(3) do |cluster|
      path = (0..).each.map { |i| "list#{i}" }.find! { |name| cluster.primary(name) != cluster.servers[0] }
      other = (0..).each.map { |i| "other#{i}" }.find! { |name| cluster.primary(name) == cluster.servers[0] }
      client = cluster.client(cluster.servers[0])
      requests = Array.new(300) { |i| Request.new("list.push", path, [i.to_i64] of Tremula::Value) }
      requests << Request.new("list.len", path)
      requests << Request.new("set", other, "x")
      result = in_background { client.pipeline(requests).as(Tremula::Value) }
      cluster.primary(path).abort
      # Other slots don't have to wait.
      client.set(other, "y").should be_true
      replies = result.receive.as(Array(Tremula::Value))
      replies[..299].should eq (1_i64..300_i64).to_a
      replies[300].should eq 300
      client.list_range(path).should eq (0_i64..299_i64).to_a
    end
  end

  it "holds writes for as long as there is no primary" do
    with_cluster(2, lease_ttl: 5.seconds) do |cluster|
      path = (0..).each.map { |i| "held#{i}" }.find! { |name| cluster.primary(name) != cluster.servers[0] }
      client = cluster.client(cluster.servers[0])
      done = uninitialized Channel(Tremula::Value | Exception)
      cluster.without_store do
        cluster.primary(path).abort
        done = in_background { client.incr(path).as(Tremula::Value) }
        nothing_yet(done, 1.second)
        client.send_no_reply("incr", path)
        client.metrics["held_writes"].as(Int64).should be > 0
      end
      done.receive.should eq 1
      client.get(path).should eq 2
      client.metrics["held_writes"].should eq 0
    end
  end

  it "doesn't take a client for idle whose write it holds" do
    with_cluster(1, lease_ttl: 5.seconds) do |cluster|
      patient = cluster.add(idle_timeout: 200.milliseconds)
      cluster.settle
      path = (0..).each.map { |i| "held#{i}" }.find! { |name| cluster.primary(name) != patient }
      client = cluster.client(patient)
      done = uninitialized Channel(Tremula::Value | Exception)
      cluster.without_store do
        cluster.primary(path).abort
        done = in_background { client.incr(path).as(Tremula::Value) }
        nothing_yet(done, 1.second)
      end
      done.receive.should eq 1
      eventually { client.closed? }
    end
  end

  it "doesn't read more from a client than it can hold" do
    with_cluster(2) do |cluster|
      path = (0..).each.map { |i| "many#{i}" }.find! { |name| cluster.primary(name) != cluster.servers[0] }
      client = cluster.client(cluster.servers[0])
      cluster.primary(path).abort
      requests = Array.new(3000) { Request.new("incr", path) }
      replies = in_background { client.pipeline(requests).as(Tremula::Value) }
      held = 0
      until result = (select
            when value = replies.receive then value
            when timeout(20.milliseconds) then nil
            end)
        held = Math.max(held, cluster.node(cluster.servers[0]).held_writes)
      end
      held.should be <= Tremula::Cluster::Session::MAX_WAITING
      result.should eq (1_i64..3000_i64).to_a
    end
  end

  it "holds batches and writes to many slots, too" do
    with_cluster(3) do |cluster|
      client = cluster.client(cluster.servers[0])
      children = Hash(String, Tremula::Value).new
      40.times { |i| children["s#{i}"] = i.to_i64 }
      cluster.servers[1].abort
      client.set("sessions", children.as(Tremula::Value)).should be_true
      client.get("sessions", consistency: "primary").should eq children

      cluster.add
      cluster.settle
      cluster.servers[2].abort
      results = Array.new(16) do |i|
        ops = [Request.new("incr", "sessions.s#{i}.n"), Request.new("incr", "sessions.s#{i}.n")]
        in_background { client.batch([Request.new("set", "sessions.s#{i}", Hash(String, Tremula::Value).new)] + ops).as(Tremula::Value) }
      end
      results.each { |result| result.receive.as(Hash(String, Tremula::Value))["results"].should eq [true, 1_i64, 2_i64] }

      cluster.add
      cluster.settle
      cluster.servers[3].abort
      client.del("sessions").should eq 1
      client.children("sessions").should be_empty
      cluster.settle
      cluster.check_copies
    end
  end

  it "makes writes durable if there is nothing else to rely on" do
    with_cluster(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      20.times { |i| client.incr("n").should eq i + 1 }
      cluster.servers[0].abort
      cluster.add
      cluster.settle
      cluster.client(cluster.servers[1]).get("n", consistency: "primary").should eq 20
    end
  end

  it "goes on after an outage of the object store as if nothing had happened" do
    with_cluster(2) do |cluster|
      client = cluster.client(cluster.servers[0])
      counter = Counter.new { |key| client.incr(key) }
      sleep 100.milliseconds
      cluster.stores.each_value(&.unreachable = true)
      eventually { cluster.servers.none? { |server| cluster.node(server).leased? } }
      done = in_background { client.incr("during").as(Tremula::Value) }
      nothing_yet(done, 500.milliseconds)
      cluster.stores.each_value(&.unreachable = false)
      done.receive.should eq 1
      sleep 100.milliseconds
      counter.stop
      counter.errors.should be_empty
      counter.counts.each { |key, count| client.get(key, consistency: "primary").should eq count }
    end
  end

  it "passes on the writes it holds before a node stops" do
    with_cluster(3, lease_ttl: 2.seconds) do |cluster|
      smart = cluster_client(cluster)
      counter = Counter.new { |key| smart.incr(key) }
      3.times do
        sleep 100.milliseconds
        cluster.alive.first.close
        cluster.add
        cluster.settle
      end
      counter.stop
      counter.errors.should be_empty
      reader = cluster.client(cluster.alive.first)
      counter.counts.each { |key, count| reader.get(key, consistency: "primary").should eq count }
      smart.close
    end
  end

  it "keeps pipelines of a cluster client in order when nodes fail" do
    with_cluster(3) do |cluster|
      smart = cluster_client(cluster)
      done = in_background do
        40.times do |round|
          requests = Array.new(50) { |i| Request.new("list.push", "l#{i % 5}", [(round * 50 + i).to_i64] of Tremula::Value) }
          smart.pipeline(requests).each_with_index { |size, i| size.should eq round * 10 + i // 5 + 1 }
        end
        nil.as(Tremula::Value)
      end
      2.times do
        sleep 50.milliseconds
        cluster.alive.sample.abort
        cluster.add
        cluster.settle
      end
      done.receive.should be_nil
      5.times do |key|
        smart.get("l#{key}", consistency: "primary").should eq Array.new(400) { |i| (i * 5 + key).to_i64 }
      end
      smart.close
    end
  end

  it "sends everything for a slot the same way while its primary is avoided" do
    with_cluster(3) do |cluster|
      probe = ClientProbe.new(cluster.servers.map { |server| {"127.0.0.1", server.port.not_nil!} })
      probe.avoid(cluster.node(cluster.primary("a")).id)
      requests = Array.new(60) { |i| i % 3 == 0 ? Request.new("get", "a") : Request.new("incr", "a") }
      20.times { probe.groups(requests).size.should eq 1 }
      probe.close
    end
  end

  it "lets a cluster client give up after some time" do
    with_cluster(1) do |cluster|
      server = cluster.servers[0]
      smart = Tremula::ClusterClient.new([{"127.0.0.1", server.port.not_nil!}], write_timeout: 200.milliseconds)
      smart.incr("a").should eq 1
      server.abort
      expect_raises(IO::Error) { smart.incr("a") }
      smart.close
    end
  end

  describe "ids" do
    it "recognises repeated writes on every primary the slot will ever have" do
      with_cluster(3) do |cluster|
        send = ->(number : Int32) do
          cluster.client(cluster.alive.first).call("incr", "counter", opts: options(write_id: write_id(number, 1)))
        end
        send.call(1).should eq 1
        send.call(2).should eq 2
        send.call(1).should eq 1
        # Replicas know it from the log.
        2.times do
          cluster.primary("counter").abort
          send.call(2).should eq 2
          cluster.add
          cluster.settle
        end
        # A new replica only got a copy of the state.
        send.call(3).should eq 3
        # The object store has it in the log, and then in a snapshot.
        cluster.client(cluster.alive.first).incr("counter", consistency: "durable").should eq 4
        2.times do
          cluster.alive.each(&.abort)
          cluster.add
          cluster.settle
          (1..3).each { |number| send.call(number).should eq number }
          cluster.client(cluster.alive.first).save
        end
        cluster.client(cluster.alive.first).get("counter").should eq 4
      end
    end

    it "works for all writes" do
      with_cluster(2) do |cluster|
        client = cluster.client(cluster.servers[0])
        id = options(write_id: write_id(1))
        children = Hash(String, Tremula::Value){"a" => 1_i64, "b" => 2_i64}
        2.times { client.call("set", "sessions", children, id).should be_true }
        client.get("sessions").should eq children
        batch = [Request.new("incr", "n").to_value.as(Tremula::Value)]
        2.times do
          reply = client.call("batch", value: batch, opts: options(write_id: write_id(2)))
          reply.as(Hash(String, Tremula::Value))["results"].should eq [1_i64]
        end
        2.times { client.call("del", "sessions", opts: options(write_id: write_id(3))).should eq 1 }

        ops = Tremula::Commands::Schema::WRITES
        ops.each do |op|
          definition = Tremula::Commands::Schema::OPS[op]
          Tremula::Commands::Schema.takes_common_opts?(op, definition).should be_true
        end
      end
    end

    it "rejects ids that make no sense" do
      with_cluster(1) do |cluster|
        client = cluster.client(cluster.servers[0])
        [
          write_id(1, 2), write_id(1, session: ""), write_id(1, session: "x" * 65), [1_i64] of Tremula::Value, "me",
        ].each do |id|
          expect_raises(Tremula::ClientError, /BADREQUEST/) { client.call("incr", "a", opts: options(write_id: id)) }
        end
        expect_raises(Tremula::ClientError, /BADREQUEST/) { client.call("get", "a", opts: options(write_id: write_id(1))) }
        nested = [Request.new("incr", "a", opts: options(write_id: write_id(1))).to_value.as(Tremula::Value)]
        expect_raises(Tremula::ClientError, /BADREQUEST/) { client.call("batch", value: nested) }
        client.get("a").should be_nil
      end
    end

    it "can't be used without a cluster" do
      server = Tremula::Server.new(port: 0)
      spawn server.start
      client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
      expect_raises(Tremula::ClientError, /not part of a cluster/) { client.call("incr", "a", opts: options(write_id: write_id(1))) }
      client.incr("a").should eq 1
      client.close
      server.close
    end

    it "lets go of results that nobody will ask for" do
      history = Tremula::Cluster::WriteHistory.new
      id = ->(number : Int32, oldest : Int32) { Tremula::Cluster::WriteId.new("s", number.to_i64, oldest.to_i64) }
      now = Time.utc
      history.add(id.call(1, 1), 10_i64, "one", now)
      history.add(id.call(2, 1), 11_i64, "two", now)
      history.find(id.call(1, 1)).try(&.response).should eq "one"
      history.add(id.call(3, 2), 12_i64, "three", now)
      expect_raises(Tremula::ClientError, /answered/) { history.find(id.call(1, 1)) }
      history.find(id.call(4, 2)).should be_nil

      copy = Tremula::Cluster::WriteHistory.new
      copy.load(Tremula::Wire::Codec.decode_value(Tremula::Wire::Codec.encode_value(history.to_value)))
      copy.find(id.call(2, 1)).should eq history.find(id.call(2, 1))
      copy.to_value.should eq history.to_value

      other = Tremula::Cluster::WriteId.new("t", 1_i64, 1_i64)
      history.add(other, 13_i64, nil, now + 2.hours)
      history.find(id.call(3, 2)).should be_nil
      history.find(other).should_not be_nil
      5000.times { |i| history.add(Tremula::Cluster::WriteId.new("x#{i}", 1_i64, 1_i64), 14_i64, nil, now + 2.hours) }
      history.to_value.as(Array(Tremula::Value)).size.should eq Tremula::Cluster::WriteHistory::MAX_SESSIONS
    end
  end
end

describe "Writes to binary paths" do
  it "reach all copies and the object store" do
    cluster = TestCluster.new(2)
    begin
      opts = Hash(String, Tremula::Value){"ttl_ms" => 100_000_i64}
      clients = {cluster.primary("sales.a"), cluster.replica("sales.a")}.map { |server| cluster.client(server) }
      clients.each_with_index do |client, i|
        client.call("set", Pathological::Plan.compile("sales.k#{i}"), "v", opts: opts).should be_true
        client.call("list.push", Pathological::Plan.compile("sales.list"), [i.to_i64] of Tremula::Value)
        client.call("set", Pathological::Plan.compile("sales.$0"), "v", params: ["odd.key#{i}".as(Tremula::Value)], opts: opts).should be_true
        client.call("merge", Pathological::Plan.compile("sales.$0"), {"x" => i}, params: ["odd.map".as(Tremula::Value)]).should be_true
        # Not all operations can deal with such a key.
        expect_raises(Tremula::ClientError, /INVALIDPATH/) do
          client.call("list.push", Pathological::Plan.compile("sales.$0"), [1_i64] of Tremula::Value, params: ["odd.key".as(Tremula::Value)])
        end
      end
      expected = Tremula::ValueHelpers.coerce({
        "k0" => "v", "k1" => "v", "list" => [0, 1], "odd.key0" => "v", "odd.key1" => "v", "odd.map" => {"x" => 1},
      })
      cluster.check_copies
      cluster.servers.each { |server| cluster.node(server).engine.get("sales").should eq expected }

      clients[0].call("save")
      clients[1].call("set", Pathological::Plan.compile("sales.late"), "v", opts: opts.merge(Hash(String, Tremula::Value){"consistency" => "durable"}))
      cluster.servers.each(&.abort)
      later = cluster.client(cluster.add)
      later.get("sales").should eq expected.as(Hash(String, Tremula::Value)).merge({"late" => "v"})
    ensure
      cluster.close
    end
  end
end
