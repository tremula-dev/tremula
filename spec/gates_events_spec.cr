require "./network_helper"
require "./objects/slot_copy"

private alias Fields = Hash(String, Tremula::Value)
private alias Request = Tremula::Wire::Request
private alias Objects = Tremula::Objects
private alias Ended = Tremula::Cluster::Slot::Ended

private GATEKEEPER = File.read("#{__DIR__}/objects/gatekeeper.wasm").to_slice

private def value_of(pairs) : Tremula::Value
  Tremula::ValueHelpers.coerce(pairs)
end

private def keeper(mode : String, pattern = "orders.*") : Objects::Classes
  Objects::Classes.new.tap { |all| all.add(Objects::ObjectClass.new(Objects::Pattern.new(pattern), GATEKEEPER, Objects::Limits.new, mode, mode.to_slice)) }
end

private def with_gates(size : Int32, mode : String, &)
  cluster = TestCluster.new(size) do |settings|
    settings.depth_rules = {"orders" => 2}
    settings.classes = keeper(mode)
  end
  begin
    yield cluster
  ensure
    cluster.close
  end
end

# What a write announces.
private def announced(copy : SlotCopy, op : String, path : String, value : Tremula::Value = nil, opts = nil) : Fields
  events = Channel(Tremula::Value).new(10)
  id = copy.broker.subscribe_watch(path, 1_u64) { |event| events.send(event) }
  copy.write(op, path, value, opts)
  select
  when event = events.receive
  when timeout(3.seconds)
  end
  copy.broker.unsubscribe(id)
  event.as(Fields)
end

private def seen(copy : SlotCopy, event : Fields, by user : String = "bob", watched = event["path"].as(String)) : Fields?
  copy.slot.visible_change(watched, event["path"].as(String), event, SlotCopy.caller(nil, user), copy.now)
end

private SECRET = {"state" => "new", "owner" => "ann", "secret" => "S3CRET"}

describe "Events for somebody who isn't the application itself" do
  it "have a value only if it could be read when they are sent" do
    copy = SlotCopy.new(keeper("rules")).lead
    event = announced(copy, "set", "orders.1", value_of(SECRET))
    seen(copy, event, "ann").should eq event
    seen(copy, event).should be_nil
    # Without an owner, it is for everybody. But that is something else than what was announced.
    {["del", "orders.1"], ["set", "orders.1", {"state" => "new"}]}.each do |change|
      copy.write(change[0].as(String), change[1].as(String), value_of(change[2]?))
      seen(copy, event).should eq event.reject("value")
      seen(copy, event, "ann").should eq event.reject("value")
    end
    # The same again is what can be read again.
    copy.write("set", "orders.1", value_of(SECRET))
    seen(copy, event, "ann").should eq event

    # What they watch was replaced along with other things.
    copy.write("set", "orders.1.note", "x")
    seen(copy, event, watched: "orders.1.note").should eq event.reject("value")
  end

  it "have the value of all operations that announce one" do
    copy = SlotCopy.new(keeper("accept")).lead
    copy.write("set", "orders.1", value_of({"n" => 1, "flag" => true, "map" => {"a" => 1, "b" => {"c" => 1}, "gone" => 1}}))
    [
      {"incr", "n", nil, nil}, {"decr", "n", nil, nil}, {"incr_float", "f", 1.5, nil}, {"toggle", "flag", nil, nil},
      {"stream.add", "stream", "x", nil}, {"ts.add", "ts", 1.5, nil},
      {"merge", "map", value_of({"a" => 2, "b" => {"d" => 1}, "gone" => nil}), nil}, {"set", "list", value_of([1, {"a" => 1}]), nil},
    ].each do |op, name, value, opts|
      event = announced(copy, op, "orders.1.#{name}", value, opts)
      event.has_key?("value").should be_true
      fail "#{op} lost its value: #{event} #{copy.get("orders.1.#{name}")}" unless seen(copy, event) == event
      copy.write("set", "orders.1.other", 1_i64)
      seen(copy, event).should eq event
      copy.write("del", "orders.1.#{name}")
      seen(copy, event).should eq event.reject("value")
    end
    event = announced(copy, "merge", "orders.1.map", value_of({"a" => {"b" => 1}}))
    copy.write("set", "orders.1.map.a.c", 1_i64)
    seen(copy, event).should eq event
    copy.write("set", "orders.1.map.a.b", 2_i64)
    seen(copy, event).should eq event.reject("value")
  end

  it "end if nobody can say what they may see" do
    copy = SlotCopy.new(keeper("rules")).lead
    event = announced(copy, "set", "orders.1", value_of(SECRET))
    reason = -> { seen(copy, event, "ann"); "" }
    ended = ->(on : SlotCopy) do
      seen(on, event, "ann")
      nil
  rescue ex : Ended
    ex.reason
    end
    reason.call.should eq ""
    missing = SlotCopy.new(Objects::Classes::NONE).lead(from: copy)
    ended.call(missing).should eq "failed"
    # Somebody else decides by now, about other data.
    copy.slot.follow(2_i64)
    ended.call(copy).should eq "moved"
  end

  it "have no entry of a stream that isn't there any more" do
    copy = SlotCopy.new(keeper("public")).lead
    copy.write("set", "orders.1.public", true)
    copy.write("stream.add", "orders.1.log", "secret", {id: "1-0"})
    why = ->(payload : String) do
      copy.slot.visible_entry?("orders.1.log", Tremula::Data::StreamId.parse("1-0"), payload, SlotCopy.caller(nil, "bob"), copy.now)
      nil
  rescue ex : Ended
    ex.reason
    end
    why.call("secret").should be_nil
    copy.write("stream.trim", "orders.1.log", nil, {max_len: 0_i64})
    why.call("secret").should eq "lagged"
    copy.write("del", "orders.1.log")
    why.call("secret").should eq "del"
    copy.write("stream.add", "orders.1.log", "other", {id: "1-0"})
    why.call("secret").should eq "lagged"
    copy.write("set", "orders.1.public", false)
    why.call("other").should eq "refused"
  end

  it "never tell a secret that was there for a moment" do
    with_gates(2, "rules") do |cluster|
      app = cluster.client(cluster.servers[0])
      cluster.servers.each do |server|
        bob = cluster.client(server).with_identity("bob")
        events, own = bob.watch("orders", buffer_size: 1_000), app.watch("orders", buffer_size: 1_000)
        40.times { |i| app.pipeline([Request.new("set", "orders.b#{i}", value_of(SECRET)), Request.new("del", "orders.b#{i}")]) }
        app.set("orders.last", {"state" => "new"})
        texts = {events, own}.map do |sub|
          all = Array(String).new
          while event = sub.receive?(3.seconds)
            all << event.inspect
            break if event.inspect.includes?("orders.last")
          end
          all
        end
        texts[0].count(&.includes?("S3CRET")).should eq 0
        texts[0].last.should contain "orders.last"
        # The application gets all of it.
        texts[1].count(&.includes?("S3CRET")).should eq 40
        bob.unsubscribe(events)
        app.unsubscribe(own)
        app.del("orders.last")
      end
    end
  end

  it "aren't asked for any more once they have ended" do
    with_gates(1, "public") do |cluster|
      app = cluster.client(cluster.servers[0])
      app.set("orders.1", {"public" => true, "n" => 0})
      bob = app.with_identity("bob")
      query, watch = bob.live_query("orders.1", buffer_size: 1_000), bob.stream_follow("orders.1.log", buffer_size: 1_000)
      query.receive?(3.seconds).as(Fields)["event"].should eq "initial"
      gate = cluster.node(cluster.servers[0]).gates[0]
      requests = [Request.new("set", "orders.1.public", false)]
      200.times { |i| requests << Request.new("incr", "orders.1.n") << Request.new("stream.add", "orders.1.log", i.to_i64) }
      asked = gate.asked.get
      # All of these are in the queue at once.
      app.batch(requests)
      {query, watch}.each do |sub|
        event = sub.receive?(3.seconds).as(Fields)
        {event["event"], event["reason"]}.should eq({"closed", "refused"})
        sub.receive?(100.milliseconds).should be_nil
      end
      # Once for the write, and for the first event that each of the two would have seen.
      (gate.asked.get - asked).should be <= 5
    end
  end
end
