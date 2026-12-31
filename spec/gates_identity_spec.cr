require "./network_helper"

private alias Fields = Hash(String, Tremula::Value)
private alias Request = Tremula::Wire::Request
private alias Caller = Request::Caller
private alias Objects = Tremula::Objects

private GATEKEEPER = File.read("#{__DIR__}/objects/gatekeeper.wasm").to_slice
private PROBE      = "#{__DIR__}/objects/probe.wasm"
private SECRET     = {"state" => "new", "owner" => "ann", "secret" => 7}

private def value_of(pairs) : Tremula::Value
  Tremula::ValueHelpers.coerce(pairs)
end

private def code(& : ->) : String?
  yield
  nil
rescue ex : Tremula::ClientError
  ex.code
end

private def configure(settings : Tremula::Cluster::Settings, gates = true) : Nil
  settings.depth_rules = {"orders" => 2, "items" => 2}
  return unless gates
  settings.classes = classes = Objects::Classes.new
  {"orders.*" => "rules", "items.*" => "public"}.each do |pattern, mode|
    classes.add(Objects::ObjectClass.new(Objects::Pattern.new(pattern), GATEKEEPER, Objects::Limits.new, mode, mode.to_slice))
  end
  classes.add("probe.*=#{PROBE}", Objects::Limits.new)
end

private def with_gates(size : Int32, &)
  cluster = TestCluster.new(size) { |settings| configure(settings) }
  begin
    yield cluster
  ensure
    cluster.close
  end
end

# A connection like those between nodes.
private def as_peer(cluster : TestCluster, server : Tremula::Server, & : Tremula::Client ->) : Nil
  client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
  client.auth(cluster.manifest.secret)
  yield client
ensure
  client.try(&.close)
end

# What only `ann` may do with an order that is hers. Whoever else tries it is told so.
private def secret_requests(path : String) : Array(Request)
  consistency = {"consistency" => "primary"} of String => Tremula::Value
  [
    Request.new("get", "#{path}.secret"), Request.new("get", "#{path}.secret", opts: consistency), Request.new("exists", "#{path}.secret"),
    Request.new("get", path), Request.new("get", "orders"), Request.new("get", "orders", opts: consistency), Request.new("get", "orders[*].secret"),
    Request.new("children", "#{path}.secret"), Request.new("batch", value: value_of([["get", "#{path}.secret"]])),
    Request.new("set", "#{path}.note", "x"), Request.new("incr", "#{path}.secret"), Request.new("del", path), Request.new("del", "orders"),
    Request.new("set", "#{path}.note", "x", {"consistency" => "eventual"} of String => Tremula::Value),
    Request.new("batch", value: value_of([["set", "#{path}.note", "x"]])),
    Request.new("batch", value: value_of([["set", "#{path}.note", "x"]]), opts: {"consistency" => "eventual"} of String => Tremula::Value),
    Request.new("batch", value: value_of([["get", "#{path}.note"]]), opts: {"guards" => value_of([{"path" => "#{path}.secret", "op" => "==", "value" => 7}])} of String => Tremula::Value),
    Request.new("merge", "orders", value_of({path.lchop("orders.") => {"note" => "x"}})),
  ]
end

describe "The identity of a request" do
  it "makes gates ask, whatever the token, and its absence keeps them from it" do
    auth = Tremula::Security::AuthManager.new
    auth.add_rule_spec("secret-all:all:*=a")
    auth.add_rule_spec("secret-some:some:orders=rw,probe=rwc")
    auth.add_rule_spec("secret-none:none:others=rw")
    cluster = TestCluster.new { |settings| configure(settings) }
    clients = Array(Tremula::Client).new
    begin
      2.times { cluster.add(auth) }
      cluster.settle
      {"all", "some"}.each do |token|
        cluster.servers.each_with_index do |server, i|
          client = Tremula::Client.new("127.0.0.1", server.port.not_nil!).tap(&.auth("secret-#{token}"))
          clients << client
          6.times do |j|
            path = "orders.#{token}#{i}#{j}"
            client.set(path, SECRET)
            client.get("#{path}.secret", consistency: "primary").should eq 7
            client.with_identity("ann").set("#{path}.note", "mine")
            code { client.with_identity("bob").set("#{path}.note", "his") }.should eq "DENIED"
            code { client.with_identity("bob").get("#{path}.secret", consistency: "primary") }.should eq "DENIED"
            client.set("#{path}.note", "ours")
            # Methods get both.
            client.with_identity("bob").call_method("probe.p#{j}.who").should eq "bob"
            client.with_identity("bob").call_method("probe.p#{j}.token").should eq token
            client.call_method("probe.p#{j}.who").should be_nil
            client.call_method("probe.p#{j}.token").should eq token
          end
        end
      end
      # An identity adds nothing to what the token allows.
      none = Tremula::Client.new("127.0.0.1", cluster.servers[0].port.not_nil!).tap(&.auth("secret-none"))
      clients << none
      {none, none.with_identity("ann")}.each { |client| code { client.get("orders.all00.secret") }.should eq "NOPERM" }
    ensure
      clients.each(&.close)
      cluster.close
    end
  end

  it "holds for all that can be asked, whichever node that goes through" do
    with_gates(3) do |cluster|
      apps = cluster.servers.map { |server| cluster.client(server) }
      9.times { |i| apps[i % 3].set("orders.o#{i}", SECRET) }
      cluster.check_copies
      before = apps[0].get("orders", consistency: "primary")
      apps.each do |app|
        ann, bob = app.with_identity("ann"), app.with_identity("bob")
        9.times do |i|
          secret_requests("orders.o#{i}").each do |request|
            fail "bob got through with #{request.op} #{request.path} #{request.opts}" unless code { bob.call(request) } == "DENIED"
          end
          ann.get("orders.o#{i}.secret").should eq 7
          app.get("orders.o#{i}.secret").should eq 7
        end
        ann.get("orders").as(Fields).size.should eq 9
      end
      apps[0].get("orders", consistency: "primary").should eq before
    end
  end

  it "stays with each of the requests that are sent at once" do
    with_gates(3) do |cluster|
      cluster.servers.each_with_index do |server, n|
        client = cluster.client(server)
        6.times { |i| client.set("orders.p#{n}#{i}", SECRET) }
        # These go to other nodes in groups.
        requests = (0...600).map do |i|
          request = Request.new("set", "orders.p#{n}#{i % 6}.n#{i}", i.to_i64)
          i % 3 == 0 ? request : request.with_identity(i % 3 == 1 ? "ann" : "bob")
        end
        # All of them are carried out, although only the first error is raised.
        requests.each_slice(60) { |some| code { client.pipeline(some) }.should eq "DENIED" }
        600.times { |i| client.exists?("orders.p#{n}#{i % 6}.n#{i}", consistency: "primary").should eq(i % 3 != 2) }
      end
    end
  end

  it "belongs to a batch as a whole" do
    with_gates(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      client.set("orders.1", SECRET)
      inner = Request.new("set", "orders.1.note", "x").with_identity("ann")
      code { client.batch([inner]) }.should eq "BADREQUEST"
      code { client.with_identity("ann").batch([inner]) }.should eq "BADREQUEST"
      client.with_identity("ann").batch([Request.new("set", "orders.1.note", "x")])
    end
  end

  it "can be anything but null, and not too large" do
    with_gates(2) do |cluster|
      client = cluster.client(cluster.servers[0])
      {"ann", "", 0_i64, false, 1.5, Bytes[1], value_of({"id" => 1, "roles" => ["a"]}), value_of([] of Int32)}.each do |identity|
        4.times { |i| client.with_identity(identity).call_method("probe.p#{i}.who").should eq identity }
      end
      expect_raises(ArgumentError, "can't be nil") { client.with_identity(nil) }
      {Request.new("get", "x", opts: {"identity" => nil} of String => Tremula::Value), Request.new("set", "orders.1.x", 1_i64, {"identity" => nil} of String => Tremula::Value)}.each do |request|
        code { client.call(request) }.should eq "BADREQUEST"
      end
      client.with_identity("x" * 8_000).get("x").should be_nil
      code { client.with_identity("x" * 8_192).get("x") }.should eq "BADREQUEST"
    end

    # The same without a cluster, where nobody may think that this doesn't matter.
    server = Tremula::Server.new(port: 0)
    spawn { server.start }
    eventually { server.port != nil && server.port != 0 }
    client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
    begin
      code { client.call(Request.new("get", "x", opts: {"identity" => nil} of String => Tremula::Value)) }.should eq "BADREQUEST"
      client.with_identity("ann").set("x", 1_i64)
      client.with_identity("ann").get("x").should eq 1
      code { client.with_identity("ann").call("flush") }.should eq "NOPERM"
      client.call("flush")
    ensure
      client.close
      server.close
    end
  end

  it "doesn't go with administration" do
    with_gates(2) do |cluster|
      cluster.servers.each do |server|
        client = cluster.client(server)
        {
          Request.new("save"), Request.new("shard.set_depth", value: 3_i64, opts: {"prefix" => "x"} of String => Tremula::Value), Request.new("gate.check"),
          Request.new("index.create", "items", "color", {"name" => "by_color"} of String => Tremula::Value),
          Request.new("cluster.ping"), Request.new("cluster.leave"), Request.new("cluster.nodes"),
        }.each do |request|
          answer = code { client.with_identity("ann").call(request) }
          # Some of these don't exist, or not like that.
          fail "#{request.op}: #{answer}" unless answer.in?("NOPERM", "UNKNOWNOP", "BADREQUEST")
        end
        {"save", "gate.check", "flush"}.each do |op|
          code { client.with_identity("ann").call(op) }.should eq "NOPERM"
          client.call(op)
        end
      end
    end
  end

  it "is passed on by a third node" do
    cluster = SplitCluster.new(3, lease_ttl: 10.seconds) { |settings| configure(settings) }
    begin
      a, b, _ = cluster.servers
      app = cluster.client(a)
      12.times { |i| app.set("orders.o#{i}", SECRET) }
      app.set("items.a", {"public" => true})
      app.set("items.b", {"public" => false})
      cluster.cut(a, b)
      council = cluster.node(a).@council
      eventually { council.unreachable?(cluster.node(b).id) && !council.relays(cluster.node(b).id).empty? }
      ann, bob = app.with_identity("ann"), app.with_identity("bob")
      12.times do |i|
        ann.set("orders.o#{i}.note", "mine")
        app.get("orders.o#{i}.secret", consistency: "primary").should eq 7
        secret_requests("orders.o#{i}").each do |request|
          fail "bob got through with #{request.op} #{request.path} #{request.opts}" unless code { bob.call(request) } == "DENIED"
        end
      end
      code { bob.watch("items.b") }.should eq "DENIED"
      all, own = bob.watch("items"), app.watch("items")
      other = cluster.client(b)
      other.set("items.b.n", 1_i64)
      other.set("items.a.n", 1_i64)
      all.receive?(3.seconds).as(Fields)["path"].should eq "items.a.n"
      Array.new(2) { own.receive?(3.seconds).as(Fields)["path"].as(String) }.sort!.should eq ["items.a.n", "items.b.n"]
    ensure
      cluster.close
    end
  end
end

describe "A request from another node" do
  it "does nothing if that doesn't say on whose behalf it is" do
    with_gates(2) do |cluster|
      app = cluster.client(cluster.servers[0])
      app.set("orders.1", SECRET)
      app.set("items.a", {"public" => true})
      slot = cluster.node(cluster.servers[0]).engine.router.route("orders.1").slot.not_nil!.to_i64
      primary = cluster.primary("orders.1")
      before = app.get("orders", consistency: "primary")
      text = ->(caller : Caller?) do
        opts = Fields{"slots" => value_of([slot]), "epoch" => 1_i64, "primary" => true}
        caller.try { |stated| opts["caller"] = stated.to_value }
        opts
      end
      cluster.servers.each do |server|
        as_peer(cluster, server) do |peer|
          # One of them isn't in charge, and says that it can't do this. That is TRYAGAIN, too.
          secret_requests("orders.1").each do |request|
            # Those that are about all slots go to other nodes by themselves.
            next if request.path.in?("orders", "orders[*].secret")
            fail "#{request.op} #{request.path} #{request.opts} got through" unless code { peer.call(request, forwarded: true) } == "TRYAGAIN"
          end
          code { peer.call(Request.new("get", "orders.1.secret").with_identity("ann"), forwarded: true) }.should eq "BADREQUEST"
          code { peer.call(Request.new("call", "probe.a.who"), forwarded: true) }.should eq "TRYAGAIN"
        end
      end
      as_peer(cluster, primary) do |peer|
        # Even if it was only forgotten that it is forwarded.
        code { peer.get("orders.1.secret") }.should eq "TRYAGAIN"
        read = Request.new("get", "orders").to_value
        scatter = ->(caller : Caller?) do
          answer = Fields.new
          # A node that isn't sure to be in charge at the moment answers for no slots, and says nothing about them.
          eventually do
            answer = peer.call(Request.new("cluster.scatter", value: read, opts: text.call(caller)), forwarded: true).as(Fields)
            answer["value"].should be_nil if answer["slots"] == [] of Tremula::Value
            answer["slots"] != [] of Tremula::Value
          end
          answer
        end
        code { scatter.call(nil) }.should eq "TRYAGAIN"
        code { scatter.call(Caller.user("bob")) }.should eq "DENIED"
        scatter.call(Caller.application)["value"].as(Fields).has_key?("1").should be_true

        write = Request.new("set", "orders.1.note", "x").to_value
        send = ->(caller : Array(Tremula::Value)) do
          group = [[write, ["s", 1_i64, 1_i64] of Tremula::Value] of Tremula::Value + caller] of Tremula::Value
          answer = nil.as(Tremula::Value)
          eventually do
            answer = peer.call(Request.new("cluster.write", value: value_of([group[0]]), opts: Fields{"slot" => slot, "consistency" => "eventual"}), forwarded: true).as(Array(Tremula::Value))[0].as(Array(Tremula::Value))[1]
            true
          rescue ex : Tremula::ClientError
            # It isn't sure to be in charge at the moment, so it hasn't even looked at this.
            raise ex unless ex.message.to_s.includes?("no reachable primary")
            false
          end
          answer
        end
        send.call([] of Tremula::Value).should eq "TRYAGAIN"
        send.call([Caller.user("bob").to_value] of Tremula::Value).should eq "DENIED"
        # Nothing that can't be understood is taken for the application.
        [nil, 1_i64, value_of([1, nil]), value_of([1, nil, "ann"]), value_of([2, nil, nil]), value_of([77, nil, nil])].each do |odd|
          code { peer.call(Request.new("get", "orders.1.secret", opts: Fields{"caller" => odd}), forwarded: true) }.should_not be_nil
        end
        code { peer.watch("orders.1") }.should eq "TRYAGAIN"
        code { peer.stream_follow("orders.1.log") }.should eq "TRYAGAIN"
      end
      app.get("orders", consistency: "primary").should eq before
    end
  end

  it "can't be made up by a client" do
    with_gates(2) do |cluster|
      cluster.servers.each do |server|
        client = cluster.client(server)
        client.set("orders.1", SECRET)
        {Caller.application, Caller.user("ann"), Caller::INTERNAL, Caller::REPAIR}.each do |caller|
          request = Request.new("get", "orders.1.secret", opts: Fields{"caller" => caller.to_value})
          code { client.call(request) }.should eq "BADREQUEST"
          code { client.with_identity("bob").call(request) }.should eq "BADREQUEST"
          code { client.with_identity("bob").call(request, forwarded: true) }.should_not be_nil
        end
        code { client.with_identity("bob").call(Request.new("get", "orders.1.secret"), forwarded: true) }.should_not be_nil
      end
    end
  end
end

describe "Somebody who follows changes" do
  it "is still known when gates come later" do
    cluster = TestCluster.new(2) { |settings| configure(settings, gates: false) }
    begin
      app = cluster.client(cluster.servers[0])
      # What the cluster knows about its plugins isn't the same on all nodes at once.
      as_peer(cluster, cluster.servers[1]) do |peer|
        node = cluster.node(cluster.servers[1])
        classes = Objects::Classes.new
        classes.add(Objects::ObjectClass.new(Objects::Pattern.new("items.*"), GATEKEEPER, Objects::Limits.new, "public", "public".to_slice))
        path = (0..).each.map { |i| "items.a#{i}" }.find! { |name| cluster.primary(name) == cluster.servers[1] }
        app.set(path, {"public" => false})
        events = peer.watch("items")
        app.set("#{path}.public", true)
        events.receive?(3.seconds).as(Fields)["path"].should eq "#{path}.public"
        node.slots.each { |slot| slot.classes = classes }
        # The other node doesn't know of any gates, and so doesn't say who asks. That doesn't get far.
        cluster.client(cluster.servers[1]).set("#{path}.n", 1_i64)
        # It has to begin again, and to say who that is for.
        event = events.receive?(3.seconds).as(Fields)
        {event["event"], event["reason"]}.should eq({"closed", "node_lost"})
      end
    ensure
      cluster.close
    end
  end
end
