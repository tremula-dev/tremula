require "./cluster_helper"

describe "A cluster" do
  it "is formed by nodes that share an object store" do
    with_cluster(3) do |cluster|
      cluster.servers.each_with_index { |server, i| cluster.client(server).set("key#{i}", i.to_i64).should be_true }
      cluster.servers.each do |server|
        3.times { |i| cluster.client(server).get("key#{i}").should eq i }
      end
      cluster.client(cluster.servers[0]).cluster_topology["nodes"].as(Hash(String, TaskHive::Value)).size.should eq 3
      # No node has everything.
      cluster.servers.each do |server|
        cluster.node(server).slots.count { |slot| !slot.role.none? }.should be < 16
      end
      cluster.check_copies
    end
  end

  it "gives new nodes their share without waiting for the next regular check" do
    cluster = TestCluster.new(slots: 64, lease_ttl: 30.seconds) { |settings| settings.poll_interval = 1.minute }
    begin
      3.times { cluster.add }
      cluster.settle
      cluster.add
      cluster.settle
      cluster.servers.each do |server|
        cluster.node(server).slots.count { |slot| !slot.role.none? }.should be_close(32, 2)
      end
    ensure
      cluster.close
    end
  end

  it "lets go of saved writes, also where the primary has moved to another node" do
    cluster = TestCluster.new { |settings| settings.max_log_bytes = 4_i64 * 1024 * 1024 }
    begin
      # The first one is the primary of everything until the others are there.
      cluster.add
      cluster.settle
      2.times { cluster.add }
      cluster.settle
      client = cluster.client(cluster.servers[0])
      300.times { |i| client.set("key#{i}", "x" * 10_000) }
      # A sixteenth of a quarter of that for each slot.
      eventually { cluster.servers.all? { |server| cluster.node(server).slots.all? { |slot| slot.log.bytes <= 65_536 } } }
      cluster.check_copies
    ensure
      cluster.close
    end
  end

  it "refuses requests that only nodes may send" do
    with_cluster(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      expect_raises(TaskHive::ClientError, /NOPERM/) { client.call("cluster.manifest") }
      expect_raises(TaskHive::ClientError, /NOPERM/) { client.call("replica.append", value: [] of TaskHive::Value, opts: options(from: "x", epoch: 1_i64, echo: 0_i64, complete: true)) }
      expect_raises(TaskHive::ClientError, /NOPERM/) { client.call("get", "a", forwarded: true) }
      expect_raises(TaskHive::ClientError, /NOAUTH/) { client.auth("guess") }
    end
  end

  it "works across nodes when clients have to authenticate" do
    with_cluster do |cluster|
      2.times do
        auth = TaskHive::Security::AuthManager.new
        auth.add_rule_spec("secret:app:*=rw")
        cluster.add(auth)
      end
      cluster.settle
      client = cluster.client(cluster.servers[0])
      expect_raises(TaskHive::ClientError, /NOAUTH/) { client.set("a", 1_i64) }
      client.auth("secret")
      20.times { |i| client.set("key#{i}", i.to_i64) }
      client.children.size.should eq 20
      expect_raises(TaskHive::ClientError, /NOPERM/) { client.call("cluster.manifest") }
    end
  end

  describe "with paths above the ownership roots" do
    it "combines what all nodes have" do
      with_cluster(3) do |cluster|
        client = cluster.client(cluster.servers[1])
        users = Hash(String, TaskHive::Value).new
        30.times { |i| users["u#{i}"] = Hash(String, TaskHive::Value){"n" => i.to_i64} }
        client.set("sessions", users).should be_true
        client.set("other", 1_i64)

        cluster.servers.each do |server|
          client = cluster.client(server)
          client.call("get", "sessions", opts: options(consistency: "primary")).should eq users
          client.call("children", "sessions", opts: options(consistency: "primary")).as(Array(TaskHive::Value)).size.should eq 30
          eventually { client.children(".") == ["other", "sessions"] }
          client.call("dbsize").should eq 2
          client.exists?("sessions").should be_true
          client.exists?("nothing").should be_false
          client.type("sessions").should eq "map"
          client.pttl("sessions").should eq -1
          client.pttl("nothing").should eq -2
          client.call("memory.usage", "sessions").as(Int64).should be > 1000
          top = client.memory_top(1_i64)
          top.size.should eq 1
          top[0].as(Hash(String, TaskHive::Value))["prefix"].should eq "sessions"
        end

        client.expire("sessions", ttl_ms: 60_000_i64).should be_true
        eventually { client.pttl("sessions") > 0 }
        client.persist("sessions").should be_true
        client.merge("sessions", Hash(String, TaskHive::Value){"u1" => Hash(String, TaskHive::Value){"m" => true}})
        client.get("sessions.u1").should eq({"n" => 1, "m" => true})
        expect_raises(TaskHive::ClientError, /INVALIDPATH/) { client.incr("sessions") }

        client.del("sessions").should eq 1
        client.del("sessions").should eq 0
        client.call("get", "sessions", opts: options(consistency: "primary")).should be_nil
        client.flush.should be_true
        client.call("children", ".", opts: options(consistency: "primary")).should eq [] of TaskHive::Value
        cluster.check_copies
      end
    end

    it "keeps rules and indexes the same on all nodes" do
      with_cluster(2) do |cluster|
        one, two = cluster.servers.map { |server| cluster.client(server) }
        one.shard_set_depth("tenants", 3).should be_true
        eventually { two.shard_rules["tenants"]? == 3 }
        one.index_create("mail", "sessions", "user.mail")
        expect_raises(TaskHive::ClientError, /already exists/) { two.index_create("mail", "sessions", "x") }
        20.times { |i| two.set("sessions.s#{i}", Hash(String, TaskHive::Value){"user" => Hash(String, TaskHive::Value){"mail" => "m#{i % 4}"}}) }
        {one, two}.each do |client|
          found = client.call("index.query", value: "m1", opts: options(name: "mail", consistency: "primary"))
          found.should eq ["sessions.s1", "sessions.s13", "sessions.s17", "sessions.s5", "sessions.s9"]
        end
        expect_raises(TaskHive::ClientError, /while there is data/) { one.shard_set_depth("sessions", 3) }

        # A node that joins later finds everything as well.
        cluster.add
        cluster.settle
        three = cluster.client(cluster.servers[2])
        three.shard_rules["tenants"].should eq 3
        three.index_query("mail", "m2").as(Array(TaskHive::Value)).size.should eq 5
        three.index_drop("mail").should be_true
        eventually { one.index_list.empty? }
      end
    end
  end

  it "runs batches on the slot they belong to" do
    with_cluster(3) do |cluster|
      cluster.servers.each_with_index do |server, i|
        client = cluster.client(server)
        result = client.batch([
          TaskHive::Wire::Request.new("set", "cart#{i}.a", 1_i64),
          TaskHive::Wire::Request.new("incr", "cart#{i}.a", 4_i64),
        ], consistency: "replicated")
        result["results"].should eq [true, 5]
        expect_raises(TaskHive::ClientError, /CROSSSLOT/) do
          client.batch(Array.new(10) { |j| TaskHive::Wire::Request.new("set", "k#{j}", 1_i64) })
        end
        expect_raises(TaskHive::ClientError, /CROSSSLOT/) do
          client.call("hll.merge", "cart1.h", opts: options(sources: Array.new(10) { |j| "k#{j}".as(TaskHive::Value) }))
        end
      end
      cluster.check_copies
    end
  end

  describe "reading and writing" do
    it "lets clients see their own writes, whichever node they use" do
      with_cluster(3) do |cluster|
        done = Channel(Exception?).new
        cluster.servers.each_with_index do |server, i|
          spawn do
            client = TaskHive::Client.new("127.0.0.1", server.port.not_nil!)
            300.times do |j|
              client.set("mine#{i}.k#{j % 7}", j.to_i64)
              client.get("mine#{i}.k#{j % 7}").should eq j
            end
            done.send(nil)
          rescue ex
            done.send(ex)
          end
        end
        3.times { done.receive.try { |ex| raise ex } }

        smart = TaskHive::ClusterClient.new("127.0.0.1", cluster.servers[0].port.not_nil!)
        200.times do |j|
          smart.set("smart.k#{j % 7}", j.to_i64)
          smart.get("smart.k#{j % 7}").should eq j
        end
        smart.pipeline(Array.new(100) { |j| TaskHive::Wire::Request.new("set", "p#{j}", j.to_i64) }).should eq Array.new(100, true)
        smart.pipeline(Array.new(100) { |j| TaskHive::Wire::Request.new("get", "p#{j}") }).should eq (0...100).to_a
        smart.close
      end
    end

    it "serves reads from replicas" do
      with_cluster(2) do |cluster|
        cluster.client(cluster.servers[0]).set("page", "text", consistency: "replicated")
        replica = cluster.replica("page")
        node = cluster.node(replica)
        slot = node.slots[node.engine.router.route("page").slot.not_nil!]
        eventually { node.local_route(TaskHive::DottedPath.try_parse("page").not_nil!) != nil }
        # The primary isn't needed for this.
        cluster.without_store do
          cluster.primary("page").abort
          cluster.client(replica).get("page").should eq "text"
          slot.role.replica?.should be_true
        end
        expect_raises(TaskHive::ClientError, /BADREQUEST/) { cluster.client(replica).get("page", consistency: "replicated") }
      end
    end

    it "confirms writes as far as asked for" do
      with_cluster(2) do |cluster|
        cluster.servers.each do |server|
          client = cluster.client(server)
          10.times do |i|
            client.set("r#{i}", i.to_i64, consistency: "replicated").should be_true
            node = cluster.node(cluster.replica("r#{i}"))
            node.engine.get("r#{i}").should eq i

            client.incr("d#{i}", consistency: "durable")
            primary = cluster.node(cluster.primary("d#{i}"))
            slot = primary.slots[primary.engine.router.route("d#{i}").slot.not_nil!]
            slot.stored.should eq slot.log.last_seq
          end
          expect_raises(TaskHive::ClientError, /BADREQUEST/) { client.set("a", 1_i64, consistency: "primary") }
        end
      end
    end

    it "can wait for many confirmations at once" do
      with_cluster(2) do |cluster|
        client = cluster.client(cluster.servers[0])
        requests = Array.new(2000) { |i| TaskHive::Wire::Request.new("incr", "count#{i % 5}", opts: options(consistency: "replicated")) }
        client.pipeline(requests).size.should eq 2000
        client.get("count0", consistency: "primary").should eq 400
        cluster.check_copies
      end
    end

    it "uses the object store if there is no replica" do
      with_cluster(1) do |cluster|
        client = cluster.client(cluster.servers[0])
        client.set("a", 1_i64, consistency: "replicated").should be_true
        node = cluster.node(cluster.servers[0])
        slot = node.slots[node.engine.router.route("a").slot.not_nil!]
        slot.stored.should eq slot.log.last_seq
      end
    end

    it "stores writes at once, even if nobody waits for that" do
      with_cluster(2, lease_ttl: 10.seconds) do |cluster|
        client = cluster.client(cluster.servers[0])
        client.set("warm", 1_i64)
        times = (0...20).map do |i|
          sleep 40.milliseconds
          client.set("k#{i}", i.to_i64)
          started = Time.instant
          eventually { cluster.servers.none? { |server| cluster.node(server).slots.any?(&.unsaved?) } }
          Time.instant - started
        end
        # With 20 ms between two looks.
        times.sort[10].should be < 100.milliseconds
      end
    end

    it "keeps the number of objects low" do
      with_cluster(1, lease_ttl: 10.seconds) do |cluster|
        client = cluster.client(cluster.servers[0])
        200.times { |i| client.incr("k#{i % 20}", consistency: "durable") }
        eventually(10.seconds) { cluster.store.list("log/").size <= 64 && !cluster.store.list("pack/").empty? }
        cluster.servers[0].abort
        cluster.add
        cluster.settle
        reader = cluster.client(cluster.servers[1])
        20.times { |i| reader.get("k#{i}", consistency: "primary").should eq 10 }
      end
    end

    it "can be fenced off after an upload has failed" do
      with_cluster(1, lease_ttl: 10.seconds) do |cluster|
        server = cluster.servers[0]
        client = cluster.client(server)
        client.set("a", 1_i64, consistency: "durable")
        failures = Atomic(Int32).new(0)
        cluster.stores[server].before_create = ->(name : String) do
          if name.starts_with?("log/") && failures.add(1) < 3
            raise ObjectStore::Error.new("disk full")
          end
        end
        client.set("b", 1_i64, consistency: "durable").should be_true
        failures.get.should be > 3
        # Others take the next number to fence it off, so there may not be any gaps.
        numbers = cluster.store.list("log/").map(&.rpartition('/')[2].to_i64).sort!
        numbers.should eq (1_i64..numbers.size.to_i64).to_a
      end
    end

    it "waits until the object store confirms a write" do
      with_cluster(1, lease_ttl: 10.seconds) do |cluster|
        server = cluster.servers[0]
        client = cluster.client(server)
        cluster.stores[server].before_create = ->(name : String) do
          raise ObjectStore::Error.new("disk full") if name.starts_with?("log/")
        end
        done = Channel(Bool).new(1)
        spawn { done.send(client.set("a", 1_i64, consistency: "durable")) }
        eventually { client.get("a") == 1 }
        select
        when done.receive
          fail("The write can't be durable yet")
        when timeout(300.milliseconds)
        end
        cluster.stores[server].before_create = nil
        done.receive.should be_true
        client.set("b", 1_i64, consistency: "durable").should be_true
      end
    end
  end

  describe "expiry" do
    it "drops the same things on all nodes and announces it" do
      with_cluster(2) do |cluster|
        one, two = cluster.servers.map { |server| cluster.client(server) }
        events = one.watch("sessions.a")
        one.set("sessions.a", Hash(String, TaskHive::Value){"x" => 1_i64}, ttl_ms: 150_i64)
        one.set("sessions.b.c", 1_i64)
        events.receive?(2.seconds).as(Hash(String, TaskHive::Value))["op"].should eq "set"
        two.get("sessions.a.x").should eq 1
        events.receive?(2.seconds).as(Hash(String, TaskHive::Value))["op"].should eq "expired"
        two.get("sessions.a.x").should be_nil
        cluster.check_copies
        eventually do
          cluster.servers.all? { |server| cluster.node(server).slots.sum(&.shard.expiry_heap_size) == 0 }
        end
      end
    end

    it "keeps a session alive that is only read from a replica" do
      with_cluster(2) do |cluster|
        path = "sessions.alive"
        cluster.client(cluster.primary(path)).set(path, Hash(String, TaskHive::Value){"user" => 1_i64}, idle_ttl_ms: 400_i64, consistency: "replicated")
        client = cluster.client(cluster.replica(path))
        12.times do
          sleep 100.milliseconds
          client.get("#{path}.user").should eq 1
        end
        sleep 700.milliseconds
        client.get("#{path}.user").should be_nil
      end
    end
  end

  it "evicts the same things on all nodes" do
    store = ObjectStore::MemoryObjectStore.new
    settings = TestCluster.new.settings
    servers = Array.new(2) do |i|
      engine = TaskHive::Engine.new(shard_count: 16, max_memory_bytes: 400_000_i64, eviction_policy: TaskHive::EvictionPolicy::AllKeysLRU)
      server = TaskHive::Server.new(port: 0, engine: engine, storage: TaskHive::Storage::ObjectStorage.new(store), settings: settings, node_name: "n#{i}")
      spawn { server.start }
      server
    end
    nodes = servers.map(&.cluster.not_nil!)
    eventually(15.seconds) { nodes.all? { |node| node.slots.count(&.role.primary?) == 8 && node.slots.count(&.role.replica?) == 8 } }
    client = TaskHive::Client.new("127.0.0.1", servers[0].port.not_nil!)
    1000.times { |i| client.set("big#{i}", "x" * 1000) }
    nodes.each(&.engine.total_used_bytes.should be < 500_000)
    client.call("dbsize").as(Int64).should be_close(300, 150)
    eventually { nodes[0].slots.zip(nodes[1].slots).all? { |a, b| a.log.last_seq == b.log.last_seq } }
    nodes[0].engine.children.should eq nodes[1].engine.children
    client.close
    servers.each(&.abort)
  end

  describe "subscriptions" do
    it "follow changes on any node" do
      with_cluster(3) do |cluster|
        cluster.servers.each_with_index do |server, i|
          client = cluster.client(server)
          stream = client.stream_follow("events#{i}")
          everything = client.watch(".", buffer_size: 1000)
          writer = cluster.client(cluster.servers[(i + 1) % 3])
          writer.stream_add("events#{i}", "hello")
          stream.receive?(2.seconds).as(Hash(String, TaskHive::Value))["payload"].should eq "hello"
          10.times { |j| writer.set("w#{i}x#{j}", j.to_i64) }
          paths = Set(String).new
          while paths.size < 11
            event = everything.receive?(2.seconds) || fail("Missing events, got #{paths}")
            paths << event.as(Hash(String, TaskHive::Value))["path"].as(String)
          end
          client.unsubscribe(stream)
          client.unsubscribe(everything)
        end
      end
    end

    it "follow a query over all slots" do
      with_cluster(2) do |cluster|
        client = cluster.client(cluster.servers[0])
        query = client.live_query("sessions", buffer_size: 100)
        query.receive?(2.seconds).as(Hash(String, TaskHive::Value))["value"].should be_nil
        writer = cluster.client(cluster.servers[1])
        5.times { |i| writer.set("sessions.s#{i}", i.to_i64) }
        latest : TaskHive::Value = nil
        until latest.as?(Hash(String, TaskHive::Value)).try(&.size) == 5
          latest = (query.receive?(2.seconds) || fail("Missing updates")).as(Hash(String, TaskHive::Value))["value"]
        end
      end
    end

    it "end when another node takes over" do
      with_cluster(2) do |cluster|
        path = "topic"
        primary = cluster.primary(path)
        sub = cluster.client(primary).watch(path)
        cluster.client(primary).cluster_drain
        event = sub.receive?(5.seconds).as(Hash(String, TaskHive::Value))
        event["event"].should eq "closed"
        event["reason"].should eq "moved"
        # Following it again leads to the new primary.
        eventually { cluster.node(primary).drained? || cluster.primary(path) != primary }
        again = cluster.client(primary).watch(path)
        cluster.client(primary).set(path, 1_i64)
        again.receive?(2.seconds).as(Hash(String, TaskHive::Value))["op"].should eq "set"
      end
    end
  end
end
