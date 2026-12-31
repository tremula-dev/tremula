require "./network_helper"

private alias Fields = Hash(String, Tremula::Value)
private alias Items = Array(Tremula::Value)
private alias Objects = Tremula::Objects

private KEEPER = File.read("#{__DIR__}/objects/gatekeeper.wasm").to_slice
private PROBE  = File.read("#{__DIR__}/objects/probe.wasm").to_slice
private SALE   = File.read("#{__DIR__}/../examples/objects/flash-sale/flash_sale.wasm").to_slice

private def code(& : ->) : String?
  yield
  nil
rescue ex : Tremula::ClientError
  ex.code
end

private def with_nodes(size : Int32, timeout : Time::Span = 20.seconds, &)
  cluster = SplitCluster.new(size) do |settings|
    settings.depth_rules = {"users" => 2, "sales" => 2}
    settings.switch_timeout = timeout
    # A machine that does a lot else holds up nodes for longer than the usual 60 ms all the time.
    settings.failover_timeout = 240.milliseconds
  end
  begin
    cluster.client(cluster.servers[0]).cluster_upgrade
    cluster.settle
    yield cluster
  ensure
    cluster.close
  end
end

# The gate that wants names to be texts. `other` makes it another version.
private def attach_names(client : Tremula::Client, other = false, force = false, report : Bool? = nil) : Fields
  component, settings = client.plugin_put(KEEPER), client.plugin_put("name".to_slice)
  client.plugin_attach("users.*", "names", component, settings, report: report, instructions: other ? 5_000_000_i64 : 10_000_000_i64, force: force)
end

private def attached(cluster : TestCluster) : Array(String)
  cluster.manifest.plugins.map { |plugin| "#{plugin.name}#{" (report)" if plugin.report}" }
end

private def in_order(cluster : TestCluster) : Bool
  manifest = cluster.manifest
  digests = manifest.plugins.map(&.digest)
  manifest.pending.nil? && manifest.cleanup.nil? && cluster.alive.all? do |server|
    cluster.node(server).slots.all? { |slot| slot.classes.missing.empty? && slot.classes.plugins.map(&.digest).sort! == digests.sort }
  end
end

describe "Plugins" do
  it "can be attached, replaced, taken back and detached while the cluster is in use" do
    with_nodes(3) do |cluster|
      a, b, c = cluster.servers.map { |server| cluster.client(server) }
      30.times { |i| a.set("users.u#{i}", {"name" => i % 10 == 0 ? i : "x"}) }

      # What is there already isn't all right, so nothing happens.
      error = expect_raises(Tremula::ClientError) { attach_names(a) }
      error.code.should eq "INVALIDDATA"
      error.message.not_nil!.should match /names would refuse 3 of the 30 objects .*users\.u\d*0: name: name must be text/
      attached(cluster).should be_empty
      in_order(cluster).should be_true
      b.set("users.u1.name", 1_i64)
      b.set("users.u1.name", "x")

      # It can be counted, or repaired, or accepted.
      result = attach_names(a, report: true)
      {result["changed"], result["unconfirmed"], result["before"]?}.should eq({true, [] of String, nil})
      attached(cluster).should eq ["names (report)"]
      b.gate_check["refused"].should eq 3
      result = b.plugin_attach("users.*", "names", report: false, force: true)
      result["before"].as(Fields)["refused"].should eq 3
      result["late"].as(Fields)["checked"].should eq 0
      attached(cluster).should eq ["names"]
      {a, b, c}.each { |client| code { client.set("users.new.name", 1_i64) }.should eq "REFUSED" }
      in_order(cluster).should be_true
      3.times { |i| c.set("users.u#{i * 10}.name", "x") }

      # Again changes nothing.
      before = {cluster.manifest.plugins, cluster.manifest.former, cluster.manifest.uploads}
      attach_names(c)["changed"].should be_false
      {cluster.manifest.plugins, cluster.manifest.former, cluster.manifest.uploads}.should eq before

      list = c.plugin_list
      plugin = list["plugins"].as(Items)[0].as(Fields)
      {plugin["name"], plugin["mode"], plugin["missing_on"], plugin["former"].as(Fields)["mode"]}.should eq({"names", "enforce", [] of String, "report"})
      list["stored"].as(Items).size.should eq 2
      list["pending"]?.should be_nil

      # Another version, and back.
      open = b.plugin_put("accept".to_slice)
      b.plugin_attach("users.*", "names", settings: open)["before"].as(Fields)["checked"].should eq 31 - 1
      a.set("users.new.name", 1_i64)
      code { c.plugin_roll_back("users.*", "names") }.should eq "INVALIDDATA"
      a.del("users.new")
      c.plugin_roll_back("users.*", "names")["changed"].should be_true
      code { a.set("users.new.name", 1_i64) }.should eq "REFUSED"
      # Both versions stay, and what was only uploaded doesn't.
      unused = a.plugin_put("unused".to_slice)
      b.plugin_prune.should eq [unused]
      b.plugin_prune.should be_empty

      # What is part of Tremula needs no component, and comes first.
      a.plugin_attach("users.*", "methods-only")
      attached(cluster).should eq ["methods-only", "names"]
      code { b.set("users.u1.x", 1_i64) }.should eq "REFUSED"
      a.plugin_detach("users.*", "methods-only")
      b.set("users.u1.x", 1_i64)
      b.plugin_detach("users.*", "names")["unconfirmed"].should eq [] of String
      a.set("users.new.name", 1_i64)
      in_order(cluster).should be_true
      b.plugin_prune.size.should eq 3
      a.plugin_list.should eq({"plugins" => [] of String, "stored" => [] of String})
      cluster.check_copies
    end
  end

  it "bring their methods, and let things expire as plain data once they are gone" do
    with_nodes(2) do |cluster|
      a, b = cluster.servers.map { |server| cluster.client(server) }
      code { a.call_method("sales.s1.open", {"stock" => 9}) }.should eq "NOCLASS"
      b.plugin_attach("sales.*", "sale", b.plugin_put(SALE))
      {a, b}.each_with_index do |client, i|
        client.call_method("sales.s#{i}.open", {"stock" => 9})
        client.call_method("sales.s#{i}.reserve", {"hold" => "a", "ttl_ms" => 100})
        client.call_method("sales.s#{i}.reserve", {"hold" => "b", "ttl_ms" => 1500})
      end
      eventually { a.get("sales.s0.stock", consistency: "primary") == 8 && a.get("sales.s1.stock", consistency: "primary") == 8 }
      error = expect_raises(Tremula::ClientError) { a.plugin_attach("*.s1", "other", a.plugin_put(PROBE)) }
      {error.code, error.detail}.should eq({"BADPLUGIN", "Objects can't be of two classes: sales.* and *.s1"})
      a.plugin_detach("sales.*", "sale")
      {a, b}.each { |client| code { client.call_method("sales.s0.reserve") }.should eq "NOCLASS" }
      eventually { 2.times.all? { |i| b.get("sales.s#{i}.holds", consistency: "primary") == Fields.new } }
      2.times { |i| b.get("sales.s#{i}.stock", consistency: "primary").should eq 8 }
      cluster.check_copies
    end
  end

  it "say what is wrong with them" do
    with_nodes(2) do |cluster|
      client = cluster.client(cluster.servers[1])
      hash = "a" * 64
      keeper, rubbish, wrong = client.plugin_put(KEEPER), client.plugin_put("rubbish".to_slice), client.plugin_put("no such mode".to_slice)
      problem = ->(work : Proc(Fields)) { expect_raises(Tremula::ClientError) { work.call }.message.not_nil! }
      problem.call(-> { client.plugin_attach("users.*", "x") }).should start_with "BADPLUGIN x isn't attached to users.* yet"
      problem.call(-> { client.plugin_attach("users.*", "x", hash) }).should match /BADPLUGIN .*#{hash}. Use plugin.put/
      problem.call(-> { client.plugin_attach("users.*", "x", "abc") }).should start_with "BADREQUEST"
      problem.call(-> { client.plugin_attach("users.**", "x", keeper) }).should start_with "BADREQUEST"
      problem.call(-> { client.plugin_attach("users.*", "x", keeper, instructions: 1_i64) }).should start_with "BADREQUEST"
      problem.call(-> { client.plugin_attach("users.*", "x", rubbish) }).should start_with "BADPLUGIN x can't be used for users.*"
      problem.call(-> { client.plugin_attach("users.*", "x", keeper, wrong) }).should match /BADPLUGIN .*settings are wrong/
      problem.call(-> { client.plugin_attach("users.*", "x", client.plugin_put(PROBE), report: true) }).should match /BADPLUGIN .*is no gate/
      problem.call(-> { client.plugin_roll_back("users.*", "x") }).should start_with "BADPLUGIN There was no other version"
      problem.call(-> { client.plugin_detach("users.*", "x") }).should start_with "BADPLUGIN There is no x"
      code { client.call("plugin.put", value: 1_i64) }.should eq "BADREQUEST"
      code { client.call("plugin.put", value: Bytes.new(Tremula::Storage::PluginStore::MAX_BYTES + 1)) }.should eq "TOOBIG"
      in_order(cluster).should be_true
      cluster.manifest.pending.should be_nil

      # Somebody of the application can't do any of that, whatever the token.
      ann = client.with_identity("ann")
      {"plugin.list", "plugin.prune"}.each { |op| code { ann.call(op) }.should eq "NOPERM" }
      code { ann.plugin_put(KEEPER) }.should eq "NOPERM"
      code { ann.plugin_attach("users.*", "x", keeper) }.should eq "NOPERM"
      code { ann.plugin_detach("users.*", "x") }.should eq "NOPERM"
    end
    TestCluster.new(1).tap do |cluster|
      code { cluster.client(cluster.servers[0]).plugin_put(KEEPER) }.should eq "ERR"
      cluster.manifest.format.should eq 1
    ensure
      cluster.close
    end
  end

  it "need all permissions" do
    auth = Tremula::Security::AuthManager.new
    auth.add_rule_spec("root-secret:root:*=a")
    auth.add_rule_spec("users-secret:some:users=rwcsa")
    cluster = TestCluster.new
    begin
      server = cluster.add(auth)
      eventually { cluster.node(server).ready? }
      root, some = {"root-secret", "users-secret"}.map { |token| Tremula::Client.new("127.0.0.1", server.port.not_nil!).tap(&.auth(token)) }
      root.cluster_upgrade
      attach_names(root)["changed"].should be_true
      code { attach_names(some) }.should eq "NOPERM"
      {"plugin.list", "plugin.prune"}.each { |op| code { some.call(op) }.should eq "NOPERM" }
      code { some.plugin_detach("users.*", "names") }.should eq "NOPERM"
    ensure
      cluster.close
    end
  end

  it "are changed in the order in which a connection asks for it" do
    with_nodes(3) do |cluster|
      server = cluster.servers[1]
      client = cluster.client(server)
      attach_names(client)
      names = cluster.manifest.plugins[0]
      attach = Tremula::Wire::Request.new("plugin.attach", opts: Fields{"pattern" => "users.*", "name" => "names", "instructions" => 7_000_000_i64})
      back = Tremula::Wire::Request.new("plugin.attach", opts: Fields{"pattern" => "users.*", "name" => "names", "former" => true})
      detach = Tremula::Wire::Request.new("plugin.detach", opts: Fields{"pattern" => "users.*", "name" => "names"})
      list = Tremula::Wire::Request.new("plugin.list")
      listed = ->(value : Tremula::Value) do
        value.as(Fields)["plugins"].as(Array(Tremula::Value)).map { |plugin| {plugin.as(Fields)["instructions"], plugin.as(Fields)["former"]?.try(&.as(Fields)["instructions"])} }
      end
      5.times do
        results = client.pipeline([attach, list, back, list])
        listed.call(results[1]).should eq [{7_000_000, 10_000_000}]
        listed.call(results[3]).should eq [{10_000_000, 7_000_000}]
        cluster.manifest.plugins.should eq [names]
      end

      # Nothing else has to wait, also on the same connection.
      reached, go = Channel(Nil).new, Channel(Nil).new
      cluster.node(server).on_switch = ->(phase : String) { (reached.send(nil); go.receive) if phase == "ready"; nil }
      results = Channel(Array(Tremula::Value)).new(1)
      spawn { results.send(client.pipeline([attach, list])) }
      reached.receive
      client.set("users.a.name", "x")
      client.get("users.a.name").should eq "x"
      client.exists?("users").should be_true
      # Another connection isn't kept from asking.
      cluster.client(cluster.servers[2]).plugin_list["pending"]?.should_not be_nil
      go.send(nil)
      listed.call(results.receive[1])[0][0].should eq 7_000_000
      cluster.node(server).on_switch = nil

      # An error doesn't end that.
      outcomes = client.pipeline_outcomes([detach, detach, list])
      outcomes[1].as(Tremula::ClientError).code.should eq "BADPLUGIN"
      listed.call(outcomes[2].as(Tremula::Value)).should be_empty
    end
  end

  it "aren't changed because of what was attached before somebody else's change" do
    with_nodes(3) do |cluster|
      first, second, _ = cluster.servers
      client, other = cluster.client(first), cluster.client(second)
      attach_names(client)
      attach_names(client, other: true)
      # Between looking and changing something, somebody else gets there first.
      meanwhile = ->(work : ->) do
        cluster.node(first).on_switch = ->(phase : String) do
          if phase == "described"
            cluster.node(first).on_switch = nil
            work.call
          end
          nil
        end
      end
      meanwhile.call(-> { other.plugin_attach("users.*", "names", instructions: 6_000_000_i64); nil })
      # That would be the version before the one that is the former version by now.
      code { client.plugin_roll_back("users.*", "names") }.should eq "SWITCHING"
      cluster.manifest.plugins.map(&.instructions).should eq [6_000_000]
      cluster.manifest.former.map(&.instructions).should eq [5_000_000]

      meanwhile.call(-> { other.plugin_attach("users.*", "names", report: true); nil })
      code { client.plugin_attach("users.*", "names", instructions: 8_000_000_i64) }.should eq "SWITCHING"
      cluster.manifest.plugins.map { |plugin| {plugin.instructions, plugin.report} }.should eq [{6_000_000, true}]
      client.plugin_attach("users.*", "names", instructions: 8_000_000_i64)
      cluster.manifest.plugins.map { |plugin| {plugin.instructions, plugin.report} }.should eq [{8_000_000, true}]

      # Something else doesn't matter.
      meanwhile.call(-> { other.plugin_attach("users.*", "methods-only"); nil })
      client.plugin_roll_back("users.*", "names")
      cluster.manifest.plugins.map(&.name).should eq ["methods-only", "names"]
    end
  end

  it "can be attached by a node that hasn't heard of the upgrade yet" do
    cluster = SplitCluster.new(3)
    begin
      cluster.settle
      first, second, third = cluster.servers
      cluster.stores[second].unreachable = true
      cluster.split([first, third], [second])
      cluster.client(first).cluster_upgrade["format"].should eq 2
      cluster.node(second).manifest.format.should eq 1
      code { cluster.client(second).plugin_put(KEEPER) }.should eq "NOSTORE"
      cluster.stores[second].unreachable = false
      cluster.client(second).plugin_put(KEEPER)
      cluster.heal
      attach_names(cluster.client(second))["changed"].should be_true
    ensure
      cluster.close
    end
  end

  it "are attached everywhere or nowhere if a node can't be ready" do
    with_nodes(3, timeout: 1.second) do |cluster|
      client, last = cluster.client(cluster.servers[0]), cluster.servers[2]
      attach_names(client)
      cluster.stores[last].unreadable = "plugins/"
      error = expect_raises(Tremula::ClientError) { attach_names(client, other: true) }
      {error.code, error.message.not_nil!.includes?("Missing: n2")}.should eq({"NOTREADY", true})
      attached(cluster).should eq ["names"]
      cluster.manifest.plugins[0].instructions.should eq 10_000_000
      code { client.set("users.a.name", 1_i64) }.should eq "REFUSED"
      cluster.stores[last].unreadable = nil
      eventually { in_order(cluster) }
      eventually { attach_names(client, other: true)["changed"] == true rescue false }
      cluster.manifest.plugins[0].instructions.should eq 5_000_000
      cluster.settle

      # If it doesn't respond at all, this goes on as soon as it isn't part of the cluster any more. When it is back, it
      # starts over with what there is by then.
      cluster.node(cluster.servers[0]).settings.switch_timeout = 10.seconds
      cluster.stores[last].unreachable = true
      attach_names(client)["unconfirmed"].should eq [] of String
      cluster.manifest.nodes.each_value.count { |node| !node.suspended }.should eq 2
      code { client.set("users.a.name", 1_i64) }.should eq "REFUSED"
      cluster.stores[last].unreachable = false
      cluster.settle
      eventually { in_order(cluster) }
      cluster.check_copies
    end
  end

  it "can only be changed once at a time" do
    with_nodes(2) do |cluster|
      a, b = cluster.servers.map { |server| cluster.client(server) }
      attach_names(a)
      reached, go_on = Channel(Nil).new, Channel(Nil).new
      cluster.node(cluster.servers[0]).on_switch = ->(phase : String) do
        if phase == "checked"
          reached.send(nil)
          go_on.receive
        end
        nil
      end
      done = Channel(Tremula::Value).new
      spawn { done.send(attach_names(a, other: true)["changed"]) }
      reached.receive
      pending = b.plugin_list["pending"].as(Fields)
      {pending["node"], pending["plugins"].as(Items)[0].as(Fields)["instructions"]}.should eq({"n0", 5_000_000})
      Tremula::Client.new("127.0.0.1", cluster.servers[0].port.not_nil!).tap do |same|
        {same, b}.each do |client|
          code { attach_names(client, report: true) }.should eq "SWITCHING"
          code { client.plugin_detach("users.*", "names") }.should eq "SWITCHING"
        end
        same.close
      end
      # Whatever is pending can't be deleted. A node that comes in the meantime gets it, too.
      b.plugin_prune.should be_empty
      late = cluster.add
      go_on.send(nil)
      done.receive.should be_true
      cluster.settle
      in_order(cluster).should be_true
      cluster.manifest.plugins[0].instructions.should eq 5_000_000
      code { cluster.client(late).set("users.a.name", 1_i64) }.should eq "REFUSED"
    end
  end

  {"pending", "ready", "checked", "active", "cleanup"}.each do |phase|
    it "are never half attached if the node that does it ends (#{phase})" do
      with_nodes(3) do |cluster|
        first, other = cluster.servers[0], cluster.client(cluster.servers[1])
        attach_names(other)
        rest = other.plugin_put("rest".to_slice)
        cluster.node(first).on_switch = ->(reached : String) do
          if reached == phase
            first.abort
            raise "This node is gone"
          end
          nil
        end
        client = cluster.client(first)
        expect_raises(Exception) { phase == "cleanup" ? client.plugin_prune : attach_names(client, other: true) }
        eventually(10.seconds) { in_order(cluster) }
        cluster.manifest.plugins[0].instructions.should eq(phase == "active" ? 5_000_000 : 10_000_000)
        code { other.set("users.a.name", 1_i64) }.should eq "REFUSED"
        other.plugin_prune.should eq(phase == "cleanup" ? [] of String : [rest])
        attach_names(other, report: true)["unconfirmed"].should eq [] of String
        cluster.settle
        cluster.check_copies
      end
    end
  end

  it "go on without a node that ends in the meantime" do
    with_nodes(3) do |cluster|
      client = cluster.client(cluster.servers[0])
      cluster.node(cluster.servers[0]).on_switch = ->(phase : String) { cluster.servers[2].abort if phase == "checked"; nil }
      attach_names(client)["unconfirmed"].should eq [] of String
      code { client.set("users.a.name", 1_i64) }.should eq "REFUSED"
      cluster.settle
      in_order(cluster).should be_true
    end
  end

  it "judge everything from the moment on that they are attached, and tell what came before" do
    with_nodes(3) do |cluster|
      clients = cluster.servers.map { |server| cluster.client(server) }
      stop = false
      done = Channel(Nil).new(6)
      6.times do |fiber|
        spawn do
          random = Random.new(fiber)
          writer = Tremula::Client.new("127.0.0.1", cluster.servers[fiber % 3].port.not_nil!)
          i = 0
          until stop
            i += 1
            # Now and then, a wrong one.
            begin
              writer.set("users.f#{fiber}_#{i % 300}.name", random.rand(20) == 0 ? i.to_i64 : "x")
            rescue Tremula::ClientError
            end
          end
        rescue IO::Error
          # The cluster is closed, because something else went wrong.
        ensure
          writer.try(&.close)
          done.send(nil)
        end
      end
      found = 0
      6.times do |round|
        sleep 100.milliseconds
        result = attach_names(clients[round % 3], other: round.odd?, force: true)
        # All that is wrong now was found before or afterwards. Some of the former may have been replaced since then.
        check = clients[(round + 1) % 3].gate_check
        known = {"before", "late"}.sum { |key| result[key].as(Fields)["refused"].as(Int64) }
        check["refused"].as(Int64).should be <= known
        found += result["late"].as(Fields)["refused"].as(Int64)
        clients[round % 3].plugin_detach("users.*", "names")
      end
      stop = true
      6.times { done.receive }
      found.should be > 0
      cluster.settle
      cluster.check_copies
    ensure
      stop = true
    end
  end
end
