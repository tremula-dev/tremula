require "./cluster_helper"

private alias Fields = Hash(String, Tremula::Value)

private CLASSES = Tremula::Objects::Classes.new.tap do |classes|
  limits = Tremula::Objects::Limits.new
  classes.add("sales.*=#{__DIR__}/../examples/objects/flash-sale/flash_sale.wasm", limits)
  classes.add("probe.*=#{__DIR__}/objects/probe.wasm", limits)
end

private def with_sales(nodes : Int32, &)
  cluster = TestCluster.new(nodes) do |settings|
    settings.classes = CLASSES
    settings.depth_rules = {"sales" => 2}
  end
  begin
    yield cluster
  ensure
    cluster.close
  end
end

private def call_error(client, path : String, arguments = nil, **options) : String
  expect_raises(Tremula::ClientError) { client.call_method(path, arguments, **options) }.code
end

describe "Objects in a cluster" do
  it "can be called through any node, and are the same on all" do
    with_sales(3) do |cluster|
      clients = cluster.servers.map { |server| cluster.client(server) }
      20.times { |i| clients[i % 3].call_method("sales.i#{i}.open", {"stock" => 5_i64}).should be_true }
      done = Channel(Bool).new
      200.times do |i|
        spawn do
          clients[i % 3].call_method("sales.i#{i % 20}.reserve", {"hold" => "h#{i}"})
          done.send(true)
        rescue ex : Tremula::ClientError
          done.send(!ex.message.not_nil!.includes?("sold-out"))
        end
      end
      Array.new(200) { done.receive }.count(true).should eq 100
      20.times do |i|
        item = clients[(i + 1) % 3].get("sales.i#{i}", consistency: "primary").as(Fields)
        item["stock"].should eq 0
        item["holds"].as(Fields).size.should eq 5
      end
      cluster.check_copies

      # Versions and expiries, too.
      path = "sales.i0"
      slot = cluster.node(cluster.servers[0]).engine.router.route(path).slot.not_nil!
      states = {cluster.primary(path), cluster.replica(path)}.map do |server|
        version, _, tree = cluster.node(server).slots[slot].shard.dump.as(Array(Tremula::Value))
        {version, tree}
      end
      states[0].should eq states[1]
    end
  end

  it "are in the object store before the client gets an answer" do
    with_sales(2) do |cluster|
      client = cluster.client(cluster.servers[0])
      client.call_method("sales.a.open", {"stock" => 5_i64})
      client.call_method("sales.a.reserve", {"hold" => "x"})
      # Both at once, without saving anything.
      cluster.servers.each(&.abort)
      later = cluster.client(cluster.add)
      later.call_method("sales.a.confirm", {"hold" => "x"}).should eq 1
      later.get("sales.a.stock").should eq 4

      later.call_method("sales.a.reserve", {"hold" => "y"}, consistency: "eventual").as(Fields)["quantity"].should eq 1
    end
  end

  it "have expiries that a new primary carries out" do
    with_sales(3) do |cluster|
      client = cluster.client(cluster.replica("sales.a"))
      client.call_method("sales.a.open", {"stock" => 5_i64})
      client.call_method("sales.a.reserve", {"hold" => "x", "ttl_ms" => 1_500_i64})
      client.call_method("sales.a.reserve", {"hold" => "y"})
      cluster.primary("sales.a").abort
      # Reads never see the hold and the stock at once.
      eventually(20.seconds) do
        item = client.get("sales.a", consistency: "primary").as(Fields)
        stock, holds = item["stock"].as(Int64), item["holds"].as(Fields).size
        (stock + holds).should be <= 5
        stock == 4
      end
      client.call_method("sales.a.cancel", {"hold" => "y"}).should eq 5
      cluster.check_copies
    end
  end

  it "need a permission of their own" do
    auth = Tremula::Security::AuthManager.new
    auth.add_rule_spec("caller:caller:sales=c")
    auth.add_rule_spec("reader:reader:sales=r,sales.a.reserve=c")
    auth.add_rule_spec("writer:writer:sales=rw")
    auth.add_rule_spec("admin:admin:*=a")
    with_sales(0) do |cluster|
      server = cluster.add(auth)
      cluster.settle
      connect = ->(token : String) { Tremula::Client.new("127.0.0.1", server.port.not_nil!).tap(&.auth(token)) }
      admin, caller, reader, writer = {"admin", "caller", "reader", "writer"}.map { |token| connect.call(token) }
      admin.call_method("sales.a.open", {"stock" => 5_i64}).should be_true
      caller.call_method("sales.a.reserve").as(Fields)["quantity"].should eq 1
      expect_raises(Tremula::ClientError, "NOPERM") { caller.get("sales.a.stock") }
      expect_raises(Tremula::ClientError, "NOPERM") { caller.set("sales.a.stock", 100_i64) }
      reader.call_method("sales.a.reserve").as(Fields)["quantity"].should eq 1
      call_error(reader, "sales.a.open").should eq "NOPERM"
      call_error(reader, "sales.b.reserve").should eq "NOPERM"
      call_error(writer, "sales.a.reserve").should eq "NOPERM"
      call_error(caller, "probe.a.noop").should eq "NOPERM"
      {admin, caller, reader, writer}.each(&.close)
    end
  end

  it "only take requests that make sense" do
    with_sales(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      call_error(client, "other.a.noop").should eq "NOCLASS"
      call_error(client, "sales.a.reserve").should eq "REFUSED"
      call_error(client, "sales.a.nothing").should eq "REFUSED"
      call_error(client, "sales.*.reserve").should eq "INVALIDPATH"
      call_error(client, "sales.open").should eq "NOCLASS"
      call_error(client, "sales.a.reserve", consistency: "whatever").should eq "BADREQUEST"
      expect_raises(Tremula::ClientError, "BADREQUEST") { client.call("call", "sales.a.open", 5_i64) }
      # What only primaries record.
      {"object.apply", "object.guard"}.each do |op|
        expect_raises(Tremula::ClientError, "UNKNOWNOP") { client.call(op, "sales.a", [] of Tremula::Value) }
      end
      nested = Tremula::Wire::Request.new("call", "sales.a.open", {"stock" => 1_i64} of String => Tremula::Value)
      expect_raises(Tremula::ClientError) { client.batch([nested]) }
      client.exists?("sales.a").should be_false
      client.call_method("probe.a.incr").should eq 1
      events = client.watch("probe")
      client.call_method("probe.a.incr").should eq 2
      events.receive.as(Fields)["path"].should eq "probe.a.number"
    end
  end

  it "say so if a server can't have any" do
    server = Tremula::Server.new(port: 0)
    spawn server.start
    eventually { !server.port.nil? }
    client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
    call_error(client, "sales.a.reserve").should eq "NOCLASS"
    client.close
    server.close
  end
end
