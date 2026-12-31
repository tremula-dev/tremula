require "http/client"
require "./cluster_helper"

private alias Fields = Hash(String, Tremula::Value)
private alias Request = Tremula::Wire::Request
private alias Client = Tremula::Client

private KEEPER = "#{__DIR__}/objects/gatekeeper.wasm"

private def value_of(pairs) : Tremula::Value
  Tremula::ValueHelpers.coerce(pairs)
end

private def keeper(classes : Tremula::Objects::Classes, pattern : String, mode : String, report = false) : Nil
  limits = Tremula::Objects::Limits.new
  classes.add(Tremula::Objects::ObjectClass.new(Tremula::Objects::Pattern.new(pattern), File.read(KEEPER).to_slice, limits, mode, mode.to_slice), report)
end

# Runs the block with a cluster that has gates, and with clients for each of its nodes: one of the application
# itself, and one of each of its users.
private def with_gates(nodes : Int32, configure : Tremula::Objects::Classes -> Nil, depth : Int32 = 2, &)
  classes = Tremula::Objects::Classes.new
  configure.call(classes)
  cluster = TestCluster.new(nodes) do |settings|
    settings.classes = classes
    settings.depth_rules = {"orders" => depth, "items" => depth, "users" => depth}
  end
  begin
    app = cluster.servers.map { |server| cluster.client(server) }
    yield cluster, app, app.map(&.with_identity("ann")), app.map(&.with_identity("bob"))
  ensure
    cluster.close
  end
end

private def code(& : ->) : String?
  yield
  nil
rescue ex : Tremula::ClientError
  ex.code
end

private RULES = ->(classes : Tremula::Objects::Classes) { keeper(classes, "orders.*", "rules") }

describe "Gates in a cluster" do
  it "know who asks, whichever node that goes through" do
    with_gates(3, RULES) do |cluster, _, anns, bobs|
      12.times do |i|
        ann, bob = anns[i % 3], bobs[(i + 1) % 3]
        {"replicated", "eventual", "durable"}.each_with_index do |level, j|
          path = "orders.o#{i}_#{j}"
          ann.set(path, {"state" => "new", "owner" => "ann", "secret" => 7}, consistency: level)
          ann.set("#{path}.note", "mine", consistency: level)
          code { bob.set("#{path}.note", "his", consistency: level) }.should eq "DENIED"
          code { bob.incr("#{path}.secret", consistency: level) }.should eq "DENIED"
          code { bob.del(path) }.should eq "DENIED"
          code { bob.batch([Request.new("set", "#{path}.note", "his")], consistency: level) }.should eq "DENIED"
          code { ann.set("#{path}.state", "sent", consistency: level) }.should eq "REFUSED"
          bob.get("#{path}.note", consistency: "primary").should eq "mine"
        end
      end
      # Each node has some of them as the primary, some as a replica, and some not at all.
      eventually { anns.all? { |client| code { client.get("orders.o11_2.note") }.nil? } }
      3.times do |node|
        12.times do |i|
          {"eventual", "primary"}.each do |level|
            anns[node].get("orders.o#{i}_0.secret", consistency: level).should eq 7
            bobs[node].get("orders.o#{i}_0.note", consistency: level).should eq "mine"
            code { bobs[node].get("orders.o#{i}_0.secret", consistency: level) }.should eq "DENIED"
            code { bobs[node].get("orders.o#{i}_0", consistency: level) }.should eq "DENIED"
          end
          code { bobs[node].exists?("orders.o#{i}_0.secret") }.should eq "DENIED"
        end
      end
      cluster.check_copies
    end
  end

  {1 => "in one slot", 2 => "in many slots"}.each do |depth, where|
    it "decide about everything that reads several objects #{where}" do
      with_gates(2, ->(classes : Tremula::Objects::Classes) { keeper(classes, "items.*", "public") }, depth) do |cluster, app, _, bobs|
        app[0].index_create("by_color", "items", "color")
        {"a" => true, "b" => false, "c" => true}.each do |name, public|
          app[0].set("items.#{name}", {"public" => public, "color" => "red"})
        end
        app[0].set("other", 1_i64)
        cluster.check_copies
        bobs.each do |bob|
          bob.get("items.a.color").should eq "red"
          {"items", "items[*]", "items[*].color", %(items[?(@.color == "red")].public), "items..color"}.each do |path|
            error = expect_raises(Tremula::ClientError) { bob.get(path) }
            # A filter of a map is an error anyway, which can come first.
            fail "#{path}: #{error.message}" unless error.code == "DENIED" || (error.code == "WRONGTYPE" && path.includes?('?'))
            error.message.not_nil!.should_not contain "items.b"
          end
          {"items", "."}.each { |path| code { bob.children(path) }.should eq "DENIED" }
          code { bob.memory_top }.should eq "DENIED"
          # What isn't for them is left out here, because it is a list of single objects.
          bob.index_query("by_color", "red").as(Array(Tremula::Value)).map(&.as(String)).sort!.should eq ["items.a", "items.c"]
          bob.index_query("by_color", "red", include_values: true).as(Fields).keys.sort!.should eq ["items.a", "items.c"]
          bob.get("other").should eq 1
        end
        app.each do |root|
          root.get("items").as(Fields).keys.sort!.should eq ["a", "b", "c"]
          root.index_query("by_color", "red").as(Array(Tremula::Value)).size.should eq 3
        end
      end
    end
  end

  {1 => "in one slot", 2 => "in many slots"}.each do |depth, where|
    it "decide about each change that somebody watches #{where}" do
      with_gates(2, ->(classes : Tremula::Objects::Classes) { keeper(classes, "items.*", "public") }, depth) do |_, app, _, bobs|
        root = app[0]
        root.set("items.a", {"public" => true})
        root.set("items.b", {"public" => false})
        bobs.each_with_index do |bob, i|
          code { bob.watch("items.b") }.should eq "DENIED"
          code { bob.live_query("items.b.color") }.should eq "DENIED"
          code { bob.live_query("items") }.should eq "DENIED"
          code { bob.stream_follow("items.b.log") }.should eq "DENIED"
          all, one, query = bob.watch("items"), bob.watch("items.a"), bob.live_query("items.a.n")
          query.receive
          root.set("items.b.n", i.to_i64)
          root.set("items.a.n", i.to_i64)
          {all, one}.each { |events| events.receive.as(Fields)["path"].should eq "items.a.n" }
          query.receive.as(Fields)["value"].should eq i

          # A write from above says what else there is.
          root.call("merge", "items", value_of({"a" => {"n" => 10 + i}, "b" => {"n" => 10}}))
          root.set("items.a.last", i.to_i64)
          {all, one}.each do |events|
            loop do
              event = events.receive.as(Fields)
              break if event["path"] == "items.a.last"
              event["path"].as(String).should_not start_with "items.b"
              # From above, there is no more to see than that it has changed.
              event["value"]?.should be_nil if event["path"] == "items"
            end
          end
          query.receive.as(Fields)["value"].should eq 10 + i
        end

        bob = bobs[1]
        root.stream_add("items.a.log", "one")
        follower, query = bob.stream_follow("items.a.log", after: "0"), bob.live_query("items.a.n")
        follower.receive.as(Fields)["payload"].should eq "one"
        query.receive
        root.set("items.a.public", false)
        root.stream_add("items.a.log", "two")
        closed = follower.receive.as(Fields)
        {closed["event"], closed["reason"]}.should eq({"closed", "refused"})
        # The next change makes it ask again.
        root.set("items.a.n", 99_i64)
        closed = query.receive.as(Fields)
        {closed["event"], closed["reason"]}.should eq({"closed", "refused"})
      end
    end
  end

  it "can check what is there already, and count what they would refuse" do
    with_gates(3, ->(classes : Tremula::Objects::Classes) { keeper(classes, "users.*", "name", report: true) }) do |cluster, app, anns, _|
      root = app[1]
      40.times { |i| root.set("users.u#{i}", i % 4 == 0 ? {"name" => i} : {"name" => "x"}) }
      root.set("others.x", {"name" => 1})
      app.each do |client|
        result = client.call("gate.check").as(Fields)
        {result["checked"], result["refused"], result["failed"]}.should eq({40, 10, 0})
        problems = result["problems"].as(Array(Tremula::Value)).map(&.as(Fields))
        problems.size.should eq 10
        problems.each do |problem|
          {problem["gate"], problem["code"], problem["problem"]}.should eq({"name", "REFUSED", "name: name must be text"})
          problem["path"].as(String).lchop("users.u").to_i.divisible_by?(4).should be_true
        end
      end
      result = root.call("gate.check", "users.u4", opts: {"examples" => 0_i64} of String => Tremula::Value).as(Fields)
      {result["checked"], result["refused"], result["problems"].as(Array(Tremula::Value)).size}.should eq({1, 1, 0})
      code { anns[0].call("gate.check") }.should eq "NOPERM"

      # All nodes are in this process, and share the gate. Checking doesn't count.
      gate = root.metrics["gates"].as(Array(Tremula::Value)).first.as(Fields)
      # It is only asked after each change, because it was the application itself that made it.
      {gate["asked"], gate["refused"], gate["unasked"]}.should eq({40, 10, 40})
      port = TCPServer.open("127.0.0.1", 0, &.local_address.port)
      admin = Tremula::AdminHttpServer.new(cluster.servers[0], port: port)
      spawn admin.start
      body = ""
      eventually { (body = HTTP::Client.get("http://127.0.0.1:#{port}/metrics").body rescue "").presence != nil }
      body.should match /^tremula_gate_unasked_total\{pattern="users\.\*",gate="name",.*\} 40$/m
      body.lines.find("", &.starts_with?("tremula_gate_refused")).should match /^tremula_gate_refused_total\{pattern="users\.\*",gate="name",mode="report",digest="[0-9a-f]+"\} \d+$/m
      admin.close
    end
  end

  it "go on after failovers, also on nodes that come later and were started without them" do
    classes = Tremula::Objects::Classes.new
    # This one only judges changes, so whoever lacks it can still answer reads.
    classes.add("users.*=#{__DIR__}/../examples/objects/order/order.wasm", Tremula::Objects::Limits.new)
    order = value_of({"customer" => "ann", "state" => "new", "total" => 0, "lines" => {} of String => Int32})
    classes.only_methods(Tremula::Objects::Pattern.new("locked.*"))
    known = true
    cluster = TestCluster.new do |settings|
      settings.classes = known ? classes : Tremula::Objects::Classes::NONE
      settings.depth_rules = {"users" => 2}
    end
    begin
      3.times { cluster.add }
      cluster.settle
      20.times { |i| cluster.client(cluster.servers[i % 3]).set("users.u#{i}", order) }
      cluster.primary("users.u1").abort
      client = cluster.client(cluster.alive[0])
      eventually(20.seconds) { code { client.set("users.u1.note", "x") }.nil? }
      20.times do |i|
        code { client.incr("users.u#{i}.total", 1_i64) }.should eq "REFUSED"
        code { client.set("locked.u#{i}.n", 1_i64) }.should eq "REFUSED"
      end

      # A node that comes later gets them from the object store, whatever its options are.
      known = false
      late = cluster.add
      cluster.settle
      owned = (0...20).select { |i| cluster.primary("users.u#{i}") == late }
      owned.should_not be_empty
      owned.each do |i|
        {client, cluster.client(late)}.each { |any| code { any.incr("users.u#{i}.total", 1_i64) }.should eq "REFUSED" }
        code { client.set("users.u#{i}.note", "y") }.should be_nil
      end
      cluster.check_copies

      # If it can't have them, it doesn't get any data.
      component = classes.plugins.find!(&.component).component.not_nil!
      store = Tremula::Storage::PluginStore.new(Tremula::Storage::ObjectStorage.new(cluster.store))
      name = cluster.manifest.uploads[component]
      store.delete([name])
      later = cluster.add
      eventually { cluster.manifest.nodes.size == cluster.alive.size }
      cluster.node(later).ready?.should be_false
      sleep 500.milliseconds
      cluster.manifest.slots.none?(&.holds?(cluster.node(later).id)).should be_true
      # It can still pass on what it is asked for.
      code { cluster.client(later).incr("users.u1.total", 1_i64) }.should eq "REFUSED"
      cluster.client(later).set("free", 1_i64)
      # As soon as it has them, it takes its share.
      store.put(File.read("#{__DIR__}/../examples/objects/order/order.wasm").to_slice, name)
      eventually { cluster.node(later).ready? }
      cluster.settle
      cluster.node(later).ready?.should be_true
      cluster.manifest.slots.any?(&.holds?(cluster.node(later).id)).should be_true
      cluster.check_copies
    ensure
      cluster.close
    end
  end

  it "stay as they are if a node is started again with other options" do
    classes = Tremula::Objects::Classes.new
    keeper(classes, "orders.*", "rules")
    old, new = classes, Tremula::Objects::Classes.new
    keeper(new, "orders.*", "accept")
    keeper(new, "users.*", "name")
    cluster = TestCluster.new { |settings| settings.classes = classes }
    begin
      attached = -> { cluster.manifest.plugins.map(&.name) }
      # As long as there is only one, its options count.
      single = cluster.add
      cluster.settle
      attached.call.should eq ["rules"]
      classes = new
      single.close
      single = cluster.add(name: "n0")
      cluster.settle
      attached.call.should eq ["accept", "name"]
      cluster.manifest.sole.should eq "n0"
      # The same after a crash.
      classes = old
      single.abort
      single = cluster.add(name: "n0")
      cluster.settle
      attached.call.should eq ["rules"]
      cluster.manifest.former.should be_empty

      # From then on, they don't.
      classes = new
      cluster.add
      cluster.settle
      attached.call.should eq ["rules"]
      cluster.manifest.sole.should be_nil
      single.close
      cluster.alive.each(&.close)
      cluster.add(name: "n0")
      cluster.settle
      attached.call.should eq ["rules"]
      code { cluster.client(cluster.alive[0]).with_identity("ann").set("orders.a", {"owner" => "bob"}) }.should_not be_nil
    ensure
      cluster.close
    end
  end
end
