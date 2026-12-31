require "http/client"
require "./cluster_helper"

private alias Fields = Hash(String, Tremula::Value)
private alias Request = Tremula::Wire::Request
private alias Client = Tremula::Client

private KEEPER = "#{__DIR__}/objects/gatekeeper.wasm"
private PEOPLE = {"ann", "bob", "root"}

private def value_of(pairs) : Tremula::Value
  Tremula::ValueHelpers.coerce(pairs)
end

private def keeper(classes : Tremula::Objects::Classes, pattern : String, mode : String, report = false) : Nil
  limits = Tremula::Objects::Limits.new
  classes.add(Tremula::Objects::ObjectClass.new(Tremula::Objects::Pattern.new(pattern), File.read(KEEPER).to_slice, limits, mode, mode.to_slice), report)
end

# Runs the block with a cluster that has gates, and with a client of each person for each of its nodes.
private def with_gates(nodes : Int32, configure : Tremula::Objects::Classes -> Nil, depth : Int32 = 2, &)
  classes = Tremula::Objects::Classes.new
  configure.call(classes)
  auth = Tremula::Security::AuthManager.new
  auth.add_rule_spec("secret-ann:ann:*=rwsc")
  auth.add_rule_spec("secret-bob:bob:*=rwsc")
  auth.add_rule_spec("secret-root:root:*=a")
  cluster = TestCluster.new do |settings|
    settings.classes = classes
    settings.depth_rules = {"orders" => depth, "items" => depth, "users" => depth}
  end
  clients = Array(Client).new
  begin
    nodes.times { cluster.add(auth) }
    cluster.settle
    people = PEOPLE.to_h do |name|
      {name, cluster.servers.map { |server| Client.new("127.0.0.1", server.port.not_nil!).tap(&.auth("secret-#{name}")).tap { |client| clients << client } }}
    end
    yield cluster, people
  ensure
    clients.each(&.close)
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
    with_gates(3, RULES) do |cluster, people|
      12.times do |i|
        ann, bob = people["ann"][i % 3], people["bob"][(i + 1) % 3]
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
      eventually { people["ann"].all? { |client| code { client.get("orders.o11_2.note") }.nil? } }
      3.times do |node|
        12.times do |i|
          {"eventual", "primary"}.each do |level|
            people["ann"][node].get("orders.o#{i}_0.secret", consistency: level).should eq 7
            people["bob"][node].get("orders.o#{i}_0.note", consistency: level).should eq "mine"
            code { people["bob"][node].get("orders.o#{i}_0.secret", consistency: level) }.should eq "DENIED"
            code { people["bob"][node].get("orders.o#{i}_0", consistency: level) }.should eq "DENIED"
          end
          code { people["bob"][node].exists?("orders.o#{i}_0.secret") }.should eq "DENIED"
        end
      end
      cluster.check_copies
    end
  end

  it "tell methods who asks, too" do
    with_gates(3, ->(classes : Tremula::Objects::Classes) { classes.add("probe.*=#{__DIR__}/objects/probe.wasm", Tremula::Objects::Limits.new) }) do |_, people|
      9.times { |i| people["ann"][i % 3].call_method("probe.p#{i // 3}.who").should eq "ann" }
    end
  end

  it "let admins do anything, whichever node that goes through, and tell about it" do
    with_gates(3, RULES) do |cluster, people|
      # In this process, all nodes share their gates.
      bypassed = -> { cluster.node(cluster.servers[0]).gates.sum(&.bypassed.get) }
      9.times do |i|
        path = "orders.o#{i}"
        people["ann"][i % 3].set(path, {"state" => "new", "owner" => "ann", "secret" => 7})
        root = people["root"][(i + 1) % 3]
        before = bypassed.call
        {"replicated", "eventual", "durable"}.each { |level| root.set("#{path}.secret", 8, consistency: level) }
        root.batch([Request.new("incr", "#{path}.secret")])
        root.get("#{path}.secret", consistency: "primary").should eq 9
        (bypassed.call - before).should eq 5
        # The result has to be valid for everybody.
        code { root.set("#{path}.state", "sent") }.should eq "REFUSED"
        code { people["bob"][i % 3].get("#{path}.secret", consistency: "primary") }.should eq "DENIED"
      end
      root = people["root"][0]
      root.get("orders", consistency: "primary").as(Fields).size.should eq 9
      root.children("orders").size.should eq 9
      root.memory_top.size.should be > 0
      before = bypassed.call
      seen = root.watch("orders.o1")
      people["ann"][1].set("orders.o1.secret", 10)
      seen.receive.as(Fields)["path"].should eq "orders.o1.secret"
      bypassed.call.should be > before
    end
  end

  it "only take those for admins who can administer everything" do
    auth = Tremula::Security::AuthManager.new
    {"*=a" => true, "*=rwsc" => false, "orders=a" => false, "orders=a,.=rw" => false, "x=r,.=a" => true}.each_with_index do |(rules, admin), i|
      auth.add_rule_spec("t#{i}:n#{i}:#{rules}")
      auth.authenticate("t#{i}").not_nil!.admin?.should eq admin
    end
  end

  it "can't be told that somebody else asks" do
    with_gates(2, RULES) do |cluster, people|
      people["ann"][0].set("orders.1", {"state" => "new", "owner" => "ann", "secret" => 7})
      ann = Request::Caller.new("ann").to_value
      root = Request::Caller.new("root", :admin).to_value
      {ann, root, value_of([nil, 1]), value_of("ann")}.each do |stated|
        {"set" => "x", "get" => nil}.each do |op, value|
          request = Request.new(op, "orders.1.secret", value, {"caller" => stated.as(Tremula::Value)} of String => Tremula::Value)
          people["bob"].each do |bob|
            code { bob.call(request) }.should eq "BADREQUEST"
            # Not even if it looks like it comes from another node.
            code { bob.call(request, forwarded: true) }.should_not be_nil
          end
        end
      end
      slot = cluster.node(cluster.servers[0]).engine.router.route("orders.1").slot.not_nil!.to_i64
      {ann, root}.each do |stated|
        message = Request.new("cluster.write", value: value_of([[["set", "orders.1.secret", 1], ["s", 1, 1], stated]]), opts: {"slot" => slot, "consistency" => "eventual"} of String => Tremula::Value)
        scatter = Request.new("cluster.scatter", value: Request.new("get", "orders").to_value, opts: {"slots" => value_of([slot]), "epoch" => 1_i64, "primary" => true, "caller" => stated.as(Tremula::Value)} of String => Tremula::Value)
        {"bob", "root"}.each do |name|
          people[name].each do |client|
            {message, scatter}.each { |request| code { client.call(request, forwarded: true) }.should_not be_nil }
            code { client.call(message, forwarded: true) }.should eq "NOPERM"
          end
        end
      end
      people["ann"][1].get("orders.1.secret", consistency: "primary").should eq 7
    end

    # Without tokens, everybody is nobody.
    cluster = TestCluster.new(2) { |settings| settings.classes = Tremula::Objects::Classes.new.tap { |classes| RULES.call(classes) } }
    begin
      client = cluster.client(cluster.servers[0])
      client.set("orders.1", {"state" => "new", "owner" => "ann"})
      {Request::Caller.new("ann"), Request::Caller.new("root", :admin)}.each do |stated|
        request = Request.new("set", "orders.1.note", "x", {"caller" => stated.to_value} of String => Tremula::Value)
        code { client.call(request) }.should eq "BADREQUEST"
        code { client.call(request, forwarded: true) }.should_not be_nil
      end
      code { client.set("orders.1.note", "x") }.should eq "DENIED"
    ensure
      cluster.close
    end
  end

  {1 => "in one slot", 2 => "in many slots"}.each do |depth, where|
    it "decide about everything that reads several objects #{where}" do
      with_gates(2, ->(classes : Tremula::Objects::Classes) { keeper(classes, "items.*", "public") }, depth) do |cluster, people|
        people["root"][0].index_create("by_color", "items", "color")
        {"a" => true, "b" => false, "c" => true}.each do |name, public|
          people["root"][0].set("items.#{name}", {"public" => public, "color" => "red"})
        end
        people["root"][0].set("other", 1_i64)
        cluster.check_copies
        people["bob"].each do |bob|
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
        people["root"].each do |root|
          root.get("items").as(Fields).keys.sort!.should eq ["a", "b", "c"]
          root.index_query("by_color", "red").as(Array(Tremula::Value)).size.should eq 3
        end
      end
    end
  end

  {1 => "in one slot", 2 => "in many slots"}.each do |depth, where|
    it "decide about each change that somebody watches #{where}" do
      with_gates(2, ->(classes : Tremula::Objects::Classes) { keeper(classes, "items.*", "public") }, depth) do |_, people|
        root = people["root"][0]
        root.set("items.a", {"public" => true})
        root.set("items.b", {"public" => false})
        people["bob"].each_with_index do |bob, i|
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

        bob = people["bob"][1]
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
    with_gates(3, ->(classes : Tremula::Objects::Classes) { keeper(classes, "users.*", "name", report: true) }) do |cluster, people|
      root = people["root"][1]
      40.times { |i| root.set("users.u#{i}", i % 4 == 0 ? {"name" => i} : {"name" => "x"}) }
      root.set("others.x", {"name" => 1})
      people["root"].each do |client|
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
      {"ann", "bob"}.each { |name| code { people[name][0].call("gate.check") }.should eq "NOPERM" }

      # All nodes are in this process, and share the gate. Checking doesn't count.
      gate = root.metrics["gates"].as(Array(Tremula::Value)).first.as(Fields)
      # It is asked before each change, and after.
      {gate["asked"], gate["refused"]}.should eq({80, 10})
      port = TCPServer.open("127.0.0.1", 0, &.local_address.port)
      admin = Tremula::AdminHttpServer.new(cluster.servers[0], port: port)
      spawn admin.start
      body = ""
      eventually { (body = HTTP::Client.get("http://127.0.0.1:#{port}/metrics").body rescue "").presence != nil }
      body.should match /^tremula_gate_bypassed_total\{pattern="users\.\*",gate="name",.*\} 0$/m
      body.lines.find("", &.starts_with?("tremula_gate_refused")).should match /^tremula_gate_refused_total\{pattern="users\.\*",gate="name",mode="report",digest="[0-9a-f]+"\} \d+$/m
      admin.close
    end
  end

  it "go on after failovers, also on nodes that come later" do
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

      # A node without the gates has all of the data, but doesn't let anybody change it.
      known = false
      late = cluster.add
      cluster.settle
      owned = (0...20).select { |i| cluster.primary("users.u#{i}") == late }
      owned.should_not be_empty
      owned.each do |i|
        {client, cluster.client(late)}.each { |any| code { any.set("users.u#{i}.note", "y") }.should eq "NOGATE" }
        client.get("users.u#{i}.customer", consistency: "primary").should_not be_nil
      end
      cluster.client(late).set("free", 1_i64)
      cluster.check_copies
    ensure
      cluster.close
    end
  end
end
