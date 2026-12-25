require "./network_helper"

private def value_of(client : TaskHive::Client, path : String) : TaskHive::Value
  client.get(path, consistency: "primary")
end

# A key, the servers that have it, primary first, and all others.
private def pick(cluster : TestCluster) : {String, TaskHive::Server, TaskHive::Server, Array(TaskHive::Server)}
  primary, replica = cluster.primary("k"), cluster.replica("k")
  {"k", primary, replica, cluster.servers - [primary, replica]}
end

private def council(cluster : TestCluster, server : TaskHive::Server) : TaskHive::Cluster::Council
  cluster.node(server).@council
end

describe "A node that can't reach another one" do
  it "has its requests passed on" do
    with_split_cluster(3, lease_ttl: 10.seconds) do |cluster|
      a, b, _ = cluster.servers
      cluster.cut(a, b)
      eventually { council(cluster, a).unreachable?(cluster.node(b).id) && !council(cluster, a).relays(cluster.node(b).id).empty? }
      client = cluster.client(a)
      # Of all slots, some are on the node that can't be reached.
      100.times { |i| client.set("k#{i}", i.to_i64).should be_true }
      100.times { |i| value_of(client, "k#{i}").should eq i }
      client.children.size.should eq 100
      client.call("dbsize").should eq 100
      # Errors arrive as they are.
      100.times do |i|
        expect_raises(TaskHive::ClientError, /WRONGTYPE/) { client.call("list.push", "k#{i}", [1_i64] of TaskHive::Value) }
      end
      client.call("flush")
      client.call("dbsize").should eq 0
    end
  end

  it "still follows changes there" do
    with_split_cluster(3, lease_ttl: 10.seconds) do |cluster|
      key, b, c, others = pick(cluster)
      a = others.first
      client = cluster.client(a)
      before = client.watch(key)
      cluster.cut(a, b)
      # Nobody waits in vain for changes that don't arrive.
      event = before.receive?(3.seconds).as(Hash(String, TaskHive::Value))
      event["event"].should eq "closed"
      event["reason"].should eq "node_lost"

      eventually { council(cluster, a).unreachable?(cluster.node(b).id) && !council(cluster, a).relays(cluster.node(b).id).empty? }
      one = client.watch(key)
      all = client.watch(".", buffer_size: 1000)
      cluster.client(c).set(key, 1_i64)
      one.receive?(3.seconds).as(Hash(String, TaskHive::Value))["path"].should eq key
      all.receive?(3.seconds).as(Hash(String, TaskHive::Value))["path"].should eq key
      # Only once, although they pass through a third node.
      cluster.client(c).set(key, 2_i64)
      all.receive?(3.seconds).as(Hash(String, TaskHive::Value))["path"].should eq key
      all.receive?(100.milliseconds).should be_nil
    end
  end

  it "doesn't take part in a cluster where nobody passes on requests for clients" do
    with_split_cluster(3) do |cluster|
      client = cluster.client(cluster.servers[0])
      request = TaskHive::Wire::Request.new("get", "x").to_value
      expect_raises(TaskHive::ClientError, /NOPERM/) { client.call("cluster.relay", value: request, opts: options(to: cluster.node(cluster.servers[1]).id)) }
      expect_raises(TaskHive::ClientError, /NOPERM/) do
        client.call("replica.salvage", value: [] of TaskHive::Value, opts: options(slot: 0_i64, term: 1_i64, seq: 1_i64, seqs: [] of TaskHive::Value))
      end
    end
  end
end

describe "A node that is cut off" do
  it "says that it has stopped, and has stored everything by then" do
    with_split_cluster(3, lease_ttl: 10.seconds) do |cluster|
      client = cluster.client(cluster.servers[2])
      200.times { |i| client.incr("k#{i % 20}") }
      # Nobody but the primary may have these yet.
      20.times { |i| client.incr("e#{i}", consistency: "eventual") }
      nodes = cluster.servers.map { |server| cluster.node(server) }
      nodes.each(&.manifest.voters.size.should(eq(3)))
      store = TaskHive::Storage::SlotStore.new(TaskHive::Storage::ObjectStorage.new(cluster.stores[cluster.servers[0]]))
      nodes.each { |node| store.withdrawal(node.id).should be_nil }
      # What they said when they had to stop, in the order in which they did.
      stopped = Array(String).new
      cluster.stores.each_value do |own|
        own.after_create = ->(name : String) do
          nodes.each { |node| stopped << node.id if !stopped.includes?(node.id) && name.includes?(node.id) && store.withdrawal(node.id) }
        end
      end
      # Nobody has a majority any more.
      cluster.split([[cluster.servers[0]], [cluster.servers[1]], [cluster.servers[2]]])
      eventually(10.seconds) { nodes.count { |node| node.ready? && node.manifest.voters == [node.id] } == 1 }
      # One could only go on because enough of them had stopped.
      stopped.size.should be >= 2
      winner = nodes.find!(&.ready?)
      nodes.each { |node| node.slots.none?(&.writable?).should be_true unless node == winner }
      total = (0...20).sum { |i| value_of(cluster.client(cluster.servers[nodes.index!(winner)]), "k#{i}").as(Int64) }
      total.should eq 200

      cluster.heal
      cluster.settle
      client.set("again", 1_i64)
      (0...20).sum { |i| value_of(client, "k#{i}").as(Int64) }.should eq 200
      # What a node stored when it stopped counts at once, and the rest when it is back.
      eventually { (0...20).all? { |i| value_of(client, "e#{i}") == 1 } }
    end
  end

  # The others wait for the statement of a node that may have more than the object store. As long
  # as it renews its lease, there is no other way for them to find out that it has stopped.
  it "says that it has stopped, even if it was fenced off before" do
    with_split_cluster(5, lease_ttl: 20.seconds) do |cluster|
      key, d, e, others = pick(cluster)
      cluster.client(d).set(key, 1_i64, consistency: "durable")
      store = TaskHive::Storage::SlotStore.new(TaskHive::Storage::ObjectStorage.new(cluster.store))
      {d, e}.each { |server| 3.times { store.fence(cluster.node(server).id) } }
      cluster.split(others, [d, e])
      eventually(5.seconds) { (value_of(cluster.client(others[0]), key) rescue nil) == 1 }
    end
  end

  it "says that it has stopped, even if that doesn't work at first" do
    with_split_cluster(5, lease_ttl: 20.seconds) do |cluster|
      key, d, e, others = pick(cluster)
      cluster.client(d).set(key, 1_i64, consistency: "durable")
      {d, e}.each do |server|
        cluster.stores[server].before_create = ->(name : String) do
          raise ObjectStore::Error.new("The object store can't be reached") if name.includes?(cluster.node(server).id)
        end
      end
      cluster.split(others, [d, e])
      # It is only up to the primary, which has tried to say so by the end of this.
      eventually { {d, e}.any? { |server| council(cluster, server).withdrawn? } }
      sleep 200.milliseconds
      {d, e}.each { |server| cluster.stores[server].before_create = nil }
      eventually(5.seconds) { (value_of(cluster.client(others[0]), key) rescue nil) == 1 }
    end
  end

  it "is waited for if it has the only copy of confirmed writes" do
    with_split_cluster(5, lease_ttl: 10.seconds) do |cluster|
      key, d, e, others = pick(cluster)
      a = others.first
      {d, e}.each { |server| cluster.stores[server].unreachable = true }
      cluster.client(d).set(key, 2_i64)
      cluster.split(others + [d], [e])
      d.abort
      # The object store lacks the write.
      sleep 500.milliseconds
      cluster.stores[e].unreachable = false
      cluster.heal
      eventually(20.seconds) { (value_of(cluster.client(a), key) rescue nil) == 2 }
    end
  end

  it "gets back what nobody else had" do
    with_split_cluster(5, lease_ttl: 1.5.seconds) do |cluster|
      key, d, e, others = pick(cluster)
      a, b, _ = others
      cluster.client(a).set("#{key}.n", 1_i64)
      cluster.client(a).set("#{key}.x", 1_i64)
      eventually { cluster.node(d).slots.all? { |slot| !slot.role.primary? || slot.settled == slot.log.last_seq } }
      {d, e}.each { |server| cluster.stores[server].unreachable = true }
      # These two confirm it to each other. Nobody else has it, and nobody can after this.
      cluster.client(d).incr("#{key}.n", 10_i64)
      cluster.client(d).set("#{key}.x", 2_i64)
      cluster.client(d).set("#{key}.y", 2_i64)
      cluster.split(others, [d, e])
      # The others can only go on once the leases are over.
      cluster.client(a).incr("#{key}.n", 100_i64)
      cluster.client(a).set("#{key}.x", 3_i64)
      value_of(cluster.client(a), "#{key}.n").should eq 101
      {d, e}.each { |server| cluster.stores[server].unreachable = false }
      cluster.heal
      eventually(15.seconds) { value_of(cluster.client(b), "#{key}.n") == 111 }
      value_of(cluster.client(b), "#{key}.x").should eq 3
      value_of(cluster.client(b), "#{key}.y").should eq 2
      cluster.settle
      cluster.check_copies
      others.sum { |server| cluster.node(server).salvaged_writes }.should be >= 3
      # Both copies return it, but it only counts once.
      others.sum { |server| cluster.node(server).conflicting_writes }.should eq 1
      eventually { cluster.alive.none? { |server| cluster.node(server).lost_writes? } }
      cluster.client(a).call("metrics").as(Hash(String, TaskHive::Value)).keys.should contain("salvaged_writes")
    end
  end

  it "can be stopped, and hands over once it can" do
    with_split_cluster(3, lease_ttl: 10.seconds) do |cluster|
      a, b, c = cluster.servers
      client = cluster.client(c)
      50.times { |i| client.set("k#{i}", i.to_i64) }
      cluster.split([a, b], [c])
      sleep 100.milliseconds
      spawn { c.close }
      sleep 400.milliseconds
      cluster.heal
      eventually(15.seconds) { cluster.node(a).manifest.nodes.size == 2 }
      50.times { |i| value_of(cluster.client(a), "k#{i}").should eq i }
    end
  end
end
