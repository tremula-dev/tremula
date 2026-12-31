require "./cluster_helper"

private alias FormatError = Tremula::Storage::FormatError

# The formats of all objects that were stored since the last call.
private def new_formats(cluster : TestCluster, seen : Set(String)) : Set(Int32)
  result = Set(Int32).new
  cluster.store.list("").each do |name|
    next unless seen.add?(name)
    bytes = cluster.store.get_if_exists(name) || next
    result << IO::ByteFormat::BigEndian.decode(UInt16, bytes[4, 2]).to_i32
  end
  result
end

describe "Upgrading a cluster" do
  it "replaces one node after the other, without losing writes or the way back" do
    cluster = TestCluster.new
    begin
      cluster.formats = 1..1
      3.times { cluster.add }
      cluster.settle
      seen = Set(String).new
      counts = Hash(String, Int64).new(0_i64)
      count = ->(server : Tremula::Server) do
        20.times do |i|
          expected = counts["k#{i}"] += 1
          cluster.client(server).incr("k#{i}", consistency: "durable").should eq(expected)
        end
      end

      cluster.formats = 1..2
      cluster.servers.dup.each do |old|
        fresh = cluster.add
        cluster.settle
        count.call(old)
        old.close
        cluster.settle
        count.call(fresh)
        next if cluster.alive.none? { |server| server.cluster.not_nil!.manifest.nodes.each_value.any?(&.formats.==(1..1)) }
        # There is still a node that would not understand it.
        result = cluster.client(fresh).cluster_upgrade
        result["format"].should eq 1
        result["waiting_for"].as(Array(Tremula::Value)).size.should be > 0
      end
      new_formats(cluster, seen).should eq Set{1}

      # Until someone wants the new format, an old node could come back.
      cluster.formats = 1..1
      old = cluster.add
      cluster.settle
      count.call(old)
      old.close
      cluster.settle

      cluster.client(cluster.alive.first).cluster_upgrade.should eq({"format" => 2})
      eventually { cluster.alive.all? { |server| cluster.node(server).manifest.format == 2 } }
      sleep 100.milliseconds
      new_formats(cluster, seen)
      count.call(cluster.alive.first)
      new_formats(cluster, seen).should eq Set{2}

      expect_raises(FormatError, /format 2, but this version only knows 1 to 1/) { cluster.add }
      cluster.check_copies
    ensure
      cluster.close
    end
  end

  it "doesn't let a node in that is too new" do
    cluster = TestCluster.new(1)
    begin
      cluster.formats = 2..3
      expect_raises(FormatError, /format 1, but this version only knows 2 to 3.*older version.*knows both/) { cluster.add }
    ensure
      cluster.close
    end
  end

  it "tells which version each node is" do
    with_cluster(2) do |cluster|
      topology = cluster.client(cluster.servers[0]).cluster_topology
      topology["format"].should eq Tremula::Storage::Format::INITIAL
      topology["nodes"].as(Hash(String, Tremula::Value)).each_value do |node|
        node.as(Hash(String, Tremula::Value))["version"].should eq Tremula::VERSION
      end
    end
  end
end

describe "A cluster of which something in the object store is damaged" do
  it "doesn't load what is wrong, but everything else" do
    with_cluster(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      40.times { |i| client.set("k#{i}", i.to_i64, consistency: "durable") }
      client.save
      cluster.servers[0].close
      damage(cluster, cluster.store.list("snap/").first)

      slot = cluster.store.list("snap/").first.split('/')[1].to_i
      server = cluster.add
      client = cluster.client(server)
      node = cluster.node(server)
      eventually { node.slots.count(&.role.loading?) == 1 }
      node.slots[slot].role.loading?.should be_true
      40.times do |i|
        next if node.engine.router.route("k#{i}").slot == slot
        client.get("k#{i}").should eq i
      end
      node.ready?.should be_false
      node.damaged_objects.should be > 0
    end
  end

  it "gets along with damaged segments that nobody needs" do
    with_cluster(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      5.times { |i| client.set("k#{i}", i.to_i64, consistency: "durable") }
      damage(cluster, cluster.store.list("log/").first)
      storage = Tremula::Storage::ObjectStorage.new(cluster.store)
      node = cluster.node(cluster.servers[0])
      store = Tremula::Storage::SlotStore.new(storage)
      5.times { |i| client.set("k#{i}", -i.to_i64, consistency: "durable") }
      store.pack(node.id, 0_i64)
      cluster.store.list("pack/").size.should eq 1
      client.save
      store.collect_garbage([node.id]) { node.manifest.slots.map(&.term) }.should be > 0
    end
  end
end

private def damage(cluster : TestCluster, name : String) : Nil
  bytes = cluster.store.get(name).dup
  bytes[bytes.size // 2] ^= 1
  cluster.store.put(name, bytes)
end
