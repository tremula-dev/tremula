require "./network_helper"

private alias Fields = Hash(String, Tremula::Value)
private alias Objects = Tremula::Objects
private alias Storage = Tremula::Storage

private KEEPER = File.read("#{__DIR__}/objects/gatekeeper.wasm").to_slice
private PROBE  = File.read("#{__DIR__}/objects/probe.wasm").to_slice
private NAME   = "name".to_slice

private def code(& : ->) : String?
  yield
  nil
rescue ex : Tremula::ClientError
  ex.code
end

private def with_nodes(size : Int32, slots : Int32 = 8, lease_ttl : Time::Span = 700.milliseconds, &)
  cluster = SplitCluster.new(size, slots: slots, lease_ttl: lease_ttl) do |settings|
    settings.depth_rules = {"users" => 2, "probe" => 2}
    settings.switch_timeout = 2.seconds
    settings.request_timeout = 2.seconds
    # A machine that does a lot else holds up nodes for longer than the usual 60 ms all the time.
    settings.failover_timeout = 240.milliseconds
  end
  begin
    cluster.client(cluster.servers[0]).cluster_upgrade
    cluster.settle
    yield cluster, cluster.client(cluster.servers[0])
  ensure
    cluster.close
  end
end

private def stored(cluster : TestCluster) : Array(String)
  Storage::PluginStore.new(Storage::ObjectStorage.new(cluster.store)).list
end

private def expect_all_there(cluster : TestCluster) : Nil
  uploads = cluster.manifest.uploads
  uploads.keys.to_set.should eq cluster.manifest.blobs
  (uploads.values - stored(cluster)).should be_empty
end

private def manifests_since(cluster : TestCluster, epoch : Int64) : Array(Tremula::Cluster::Manifest)
  (epoch..cluster.manifest.epoch).compact_map do |number|
    Storage::ObjectStorage.new(cluster.store).get?(Tremula::Cluster::Control.name(number)).try { |bytes| Tremula::Cluster::Manifest.decode(bytes) }
  end
end

# Calls the block once a component is about to be read.
private class SlowReader < FaultyStore
  def initialize(store : ObjectStore, &@before : String -> Nil)
    super(store)
  end

  def get_if_exists(path : String) : Bytes?
    @before.call(path)
    super
  end
end

describe "Plugins when something goes wrong" do
  it "aren't deleted by a node that has come to a standstill while it was cleaning up" do
    with_nodes(3) do |cluster, client|
      first, second, third = cluster.servers
      other = cluster.client(second)
      client.plugin_put(KEEPER)
      client.plugin_put(NAME)
      reached, go, done = Channel(Nil).new, Channel(Nil).new, Channel(Nil).new
      cluster.node(first).on_switch = ->(phase : String) do
        if phase == "cleanup"
          reached.send(nil)
          go.receive
        end
        nil
      end
      spawn do
        client.plugin_prune rescue nil
        done.send(nil)
      end
      reached.receive
      cluster.stores[first].unreachable = true
      cluster.split([first], [second, third])
      # Nobody can begin to use what is about to go. But the same can be uploaded again.
      other.plugin_attach("users.*", "names", other.plugin_put(KEEPER), other.plugin_put(NAME))["changed"].should be_true
      eventually(20.seconds) { cluster.manifest.cleanup.nil? }
      stored(cluster).size.should eq 2

      cluster.stores[first].unreachable = false
      cluster.split([first, second, third])
      go.send(nil)
      done.receive
      cluster.settle
      expect_all_there(cluster)
      # What isn't needed goes, and nothing else.
      other.plugin_put("rest".to_slice)
      other.plugin_prune.size.should eq 1
      expect_all_there(cluster)
      code { cluster.client(cluster.add).set("users.a.name", 1_i64) }.should eq "REFUSED"
    end
  end

  it "aren't deleted by a cleanup from before that has to be finished after a restart with options" do
    options = false
    cluster = TestCluster.new(0) do |settings|
      settings.depth_rules = {"users" => 2}
      if options
        settings.classes = classes = Objects::Classes.new
        classes.add(Objects::ObjectClass.new(Objects::Pattern.new("users.*"), KEEPER, Objects::Limits.new, "names", NAME))
      end
    end
    begin
      first = cluster.add
      eventually { cluster.node(first).ready? }
      client = cluster.client(first)
      client.cluster_upgrade
      client.plugin_put(KEEPER)
      client.plugin_put(NAME)
      cluster.node(first).on_switch = ->(phase : String) do
        if phase == "cleanup"
          first.abort
          raise "This node is gone"
        end
        nil
      end
      expect_raises(Exception) { client.plugin_prune }
      cluster.manifest.cleanup.should_not be_nil
      options = true
      second = cluster.restart(first)
      eventually(20.seconds) { cluster.node(second).ready? && cluster.manifest.cleanup.nil? }
      cluster.manifest.plugins.map(&.name).should eq ["names"]
      expect_all_there(cluster)
      stored(cluster).size.should eq 2
      options = false
      third = cluster.add
      eventually { cluster.node(third).ready? }
      code { cluster.client(third).set("users.a.name", 1_i64) }.should eq "REFUSED"
    ensure
      cluster.close
    end
  end

  it "stay as they are in all that isn't said, with a new component, too" do
    with_nodes(1) do |cluster, client|
      keeper, settings, other = client.plugin_put(KEEPER), client.plugin_put(NAME), client.plugin_put("accept".to_slice)
      now = -> { cluster.manifest.plugins[0] }
      client.plugin_attach("users.*", "names", keeper, settings, report: true, instructions: 5_000_000_i64, isolated: true)
      before = now.call
      client.plugin_attach("users.*", "names", keeper)["changed"].should be_false
      now.call.should eq before
      # This one is no gate, and takes no settings.
      probe = client.plugin_put(PROBE)
      expect_raises(Tremula::ClientError, /can't have mode=report/) { client.plugin_attach("users.*", "names", probe, "") }
      expect_raises(Tremula::ClientError, /takes no settings.*settings that were there before/) { client.plugin_attach("users.*", "names", probe, report: false) }
      now.call.should eq before
      client.plugin_attach("users.*", "names", probe, "", report: false)
      now.call.should eq before.copy_with(component: probe, settings: nil, interfaces: ["object", "expiry"], report: false)
      client.plugin_attach("users.*", "names", keeper, other, report: true)
      now.call.should eq before.copy_with(settings: other)
      client.plugin_attach("users.*", "names", keeper, settings, report: false, isolated: false)
      now.call.should eq before.copy_with(report: false, isolated: false)
      # Without a component, too.
      code { client.plugin_attach("users.*", "names", settings: "") }.should eq "BADPLUGIN"
      now.call.should eq before.copy_with(report: false, isolated: false)

      # What is part of Tremula has nothing to be kept.
      client.plugin_attach("users.*", "methods-only")
      client.plugin_attach("users.*", "methods-only")["changed"].should be_false
      client.plugin_attach("users.*", "methods-only", keeper, settings)
      cluster.manifest.plugins.map(&.instructions).sort!.should eq [5_000_000, Objects::Limits.new.instructions]
    end
  end

  it "are attached even if it can't be found out what came in the meantime" do
    with_nodes(3) do |cluster, client|
      first, second, third = cluster.servers
      40.times { |i| client.set("users.u#{i}.name", "x") }
      cluster.node(first).on_switch = ->(phase : String) do
        case phase
        when "checked" then 40.times { |i| cluster.client(second).set("users.u#{i}.name", 1_i64) }
        when "active" then cluster.split([first], [second], [third], state: :refusing)
        cluster.stores.each_value(&.unreachable = true)
        end
        nil
      end
      result = client.plugin_attach("users.*", "names", client.plugin_put(KEEPER), client.plugin_put(NAME))
      result["changed"].should be_true
      late = result["late"].as(Fields)
      late["incomplete"].as(String).should_not be_empty
      late["checked"].as(Int64).should be < 40
      cluster.manifest.plugins.map(&.name).should eq ["names"]
      cluster.node(first).on_switch = nil
      cluster.stores.each_value(&.unreachable = false)
      cluster.split([first, second, third])
      cluster.settle
      client.gate_check["refused"].should eq 40
      client.gate_check.has_key?("incomplete").should be_false
    end
  end

  it "never get a name again that was deleted while somebody began to use it" do
    with_nodes(2) do |cluster, client|
      first, second = cluster.servers
      other = cluster.client(second)
      keeper, settings = client.plugin_put(KEEPER), client.plugin_put(NAME)
      names = stored(cluster)
      begun = false
      # The attach knows the names, but nobody else knows about it, yet.
      cluster.stores[first].before_create = ->(path : String) do
        if path.starts_with?("manifest/") && !begun
          begun = true
          other.plugin_prune
          cluster.stores.each_value(&.unreadable = "plugins/")
        end
        nil
      end
      cluster.node(first).on_switch = ->(phase : String) do
        if phase == "pending"
          cluster.stores.each_value(&.unreadable = nil)
          other.plugin_put(KEEPER)
          other.plugin_put(NAME)
        end
        nil
      end
      code { client.plugin_attach("users.*", "names", keeper, settings) }.should_not be_nil
      begun.should be_true
      (stored(cluster) & names).should be_empty
      cluster.node(first).on_switch = nil
      client.plugin_attach("users.*", "names", keeper, settings)["unconfirmed"].should eq [] of String
      # A request of the first cleanup arrives late.
      Storage::PluginStore.new(Storage::ObjectStorage.new(cluster.store)).delete(names)
      expect_all_there(cluster)
    end
  end

  it "are only confirmed by nodes that were asked, also if a request is repeated" do
    with_nodes(3) do |cluster, client|
      first, second, third = cluster.servers
      keeper, settings = client.plugin_put(KEEPER), client.plugin_put(NAME)
      client.plugin_attach("users.*", "names", keeper, settings)
      epoch, id = cluster.manifest.epoch, cluster.node(third).id
      # Otherwise, the second one would ask on behalf of the first.
      {first, second}.each { |server| cluster.link(server, third).set(:dropping, replies_only: true) }
      answer = client.plugin_attach("users.*", "names", keeper, settings).as(Fields)
      answer["changed"].should be_false
      # It can't answer. So either that is known, or it can't do anything any more, because it was suspended.
      suspended = manifests_since(cluster, epoch).any?(&.nodes[id].suspended)
      (answer["unconfirmed"] == ["n2"] || suspended).should be_true
    end
  end

  it "are used as soon as they are there, whatever else is missing" do
    with_nodes(1) do |cluster, client|
      client.plugin_attach("users.*", "names", client.plugin_put(KEEPER), client.plugin_put(NAME))
      client.plugin_attach("probe.*", "probe", client.plugin_put(PROBE))
      client.set("users.a.name", "x", consistency: "durable")
      names, probe = cluster.manifest.plugins.map { |plugin| plugin.blobs.map { |hash| "plugins/#{cluster.manifest.uploads[hash]}" } }
      cluster.servers[0].abort
      contents = (names + probe).to_h { |path| {path, cluster.store.get(path)} }
      contents.each_key { |path| cluster.store.delete(path) }
      again = cluster.restart(cluster.servers[0])
      eventually { cluster.node(again).classes.missing.map(&.name) == ["names", "probe"] }
      # One is back, and nobody can say about the other one at the moment.
      cluster.stores[again].unreadable = probe[0]
      names.each { |path| cluster.store.put(path, contents[path]) }
      eventually { cluster.node(again).classes.missing.map(&.name) == ["probe"] }
      cluster.store.put(probe[0], contents[probe[0]])
      cluster.stores[again].unreadable = nil
      eventually { cluster.node(again).classes.missing.empty? }
      code { cluster.client(again).set("users.a.name", 1_i64) }.should eq "REFUSED"
      cluster.client(again).call_method("probe.a.incr").should eq 1
    end
  end

  it "can be expensive for objects on another node" do
    # All objects of a slot together take longer than this, but a part of them must not.
    with_nodes(2, slots: 2, lease_ttl: 1.5.seconds) do |cluster, client|
      objects = (0...120).map { |i| "users.u#{i}" }
      objects.each { |path| client.set(path, {"trigger" => "spin"}) }
      epoch = cluster.manifest.epoch
      # Each object takes all of these.
      result = client.plugin_attach("users.*", "hog", client.plugin_put(KEEPER), client.plugin_put("hog".to_slice), instructions: 400_000_000_i64, force: true)
      {result["before"].as(Fields)["checked"], result["before"].as(Fields)["failed"]}.should eq({120, 120})
      # Nobody was taken for dead in the meantime. A copy may have been too slow for a moment, though.
      manifests = manifests_since(cluster, epoch)
      manifests.size.should be >= 3
      manifests.flat_map(&.nodes.values).none?(&.suspended).should be_true
      manifests.map(&.slots.map(&.primary)).uniq!.size.should eq 1
    end
  end

  it "are in a backup as they are at its end" do
    {false, true}.each do |skip|
      with_nodes(1) do |cluster, client|
        keeper, settings = client.plugin_put(KEEPER), client.plugin_put(NAME)
        client.plugin_attach("users.*", "names", keeper, settings)
        client.plugin_attach("users.*", "other", keeper, client.plugin_put("accept".to_slice))
        client.set("users.x.name", "x", consistency: "durable")
        done = false
        store = SlowReader.new(cluster.store) do |path|
          if path.starts_with?("plugins/") && !done
            done = true
            client.plugin_detach("users.*", "names")
            client.plugin_prune
          end
        end
        backup = Storage::Backup.new(Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new))
        info = backup.create(Storage::ObjectStorage.new(store), skip_damaged: skip)
        done.should be_true
        info.manifest.plugins.map(&.name).should eq ["other"]
        info.complete?.should be_true
        backup.verify(info)

        # But what is really missing is told.
        cluster.store.delete("plugins/#{cluster.manifest.uploads[keeper]}")
        source = Storage::ObjectStorage.new(cluster.store)
        if skip
          info = backup.create(source, "second", skip_damaged: true)
          {info.complete?, info.lacking}.should eq({false, [keeper]})
          backup.info("second").lacking.should eq [keeper]
          backup.verify(info)
          # It doesn't take the place of a complete one.
          backup.prune(1).should be_empty
        else
          expect_raises(Storage::DamagedError, "A plugin can't be copied") { backup.create(source, "second") }
        end
      end
    end
  end
end
