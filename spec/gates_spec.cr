require "spec"
require "log/spec"
require "../src/tremula-server"
require "./objects/slot_copy"
require "./objects/random_writes"

private alias Request = Tremula::Wire::Request
private alias Caller = Tremula::Wire::Request::Caller
private alias Objects = Tremula::Objects
private alias Schema = Tremula::Commands::Schema

private GATEKEEPER = {{ read_file("#{__DIR__}/objects/gatekeeper.wasm") }}.to_slice
private PROBE      = {{ read_file("#{__DIR__}/objects/probe.wasm") }}.to_slice
private LIMITS     = Objects::Limits.new(instructions: 2_000_000_u64)

private def value_of(pairs) : Tremula::Value
  Tremula::ValueHelpers.coerce(pairs)
end

private def batch(requests : Array(Request)) : Request
  operations = [] of Tremula::Value
  requests.each { |request| operations << request.to_value }
  Request.new("batch", value: operations)
end

# So that a call can take a while, as on a machine that has a lot to do.
class Tremula::Objects::Invocation
  class_property stall = Time::Span.zero
  class_property steps = 0

  def exists(path : Tremula::DottedPath?, result : Result) : Nil
    @@steps += 1
    sleep @@stall if @@stall.positive?
    previous_def
  end

  def check_writable : Nil
    @@steps += 1
    previous_def
  end
end

# Going back to what was there before takes as long as all that a write has done.
class Tremula::Shard
  class_property went_back = 0

  def as_before(& : -> T) : T forall T
    @@went_back += 1
    previous_def { yield }
  end
end

# Notes what it is asked about, and refuses if that is wanted.
private class Watcher < Objects::Gate
  property? strict = false
  property? closed = false
  getter changes = Array({String, String, Array(String)}).new
  getter accesses = Array({String, String, String}).new

  def initialize(pattern : String, name = "watcher", report = false, @authorizing : Bool = false)
    super(Objects::Pattern.new(pattern), name, report)
  end

  def checks? : Bool
    true
  end

  def authorizes? : Bool
    @authorizing
  end

  def check(invocation : Objects::Invocation, change : Objects::ChangeOf) : Objects::Refusal?
    @changes << {change.name, change.operation, change.paths}
    Objects::Refusal.new("strict", "nothing may change") if strict?
  end

  def authorize(invocation : Objects::Invocation, access : Objects::AccessTo) : Objects::Refusal?
    @accesses << {access.name, access.operation, access.path}
    Objects::Refusal.new("closed", "nobody may do anything") if closed?
  end

  def clear : self
    @changes.clear
    @accesses.clear
    self
  end
end

# Costs as much as 10 million instructions each time.
private class Greedy < Watcher
  def overhead : Int64
    10_000_000_i64
  end
end

private def classes(*gates : Objects::Gate) : Objects::Classes
  Objects::Classes.new.tap { |all| gates.each { |gate| all.gates << gate } }
end

private def keeper(mode : String, pattern = "orders.*", limits = LIMITS, report = false) : Objects::Classes
  Objects::Classes.new.tap { |all| all.add(Objects::ObjectClass.new(Objects::Pattern.new(pattern), GATEKEEPER, limits, mode, mode.to_slice), report) }
end

# One of everything, so that each operation has something to change.
private def fill(copy : SlotCopy, base : String) : Nil
  copy.write("set", "#{base}.n", 5_i64)
  copy.write("set", "#{base}.flag", true)
  copy.write("set", "#{base}.any", value_of({"a" => 1, "b" => "text"}), {ttl_ms: 1_000_000_i64})
  copy.write("list.push", "#{base}.list", value_of([1, 2, 3]))
  copy.write("set.add", "#{base}.set", value_of(["m1", "m2", 1, 2]))
  copy.write("stream.add", "#{base}.stream", "one", {id: "1-0"})
  copy.write("stream.add", "#{base}.stream", "two", {id: "2-0"})
  copy.write("stream.group.create", "#{base}.stream", nil, {group: "g0", start: "0"})
  copy.write("stream.group.read", "#{base}.stream", nil, {group: "g0", consumer: "c", count: 1_i64})
  copy.write("zset.add", "#{base}.zset", value_of([["m1", 1], ["m2", 2]]))
  copy.write("bloom.add", "#{base}.bloom", value_of(["x"]))
  copy.write("hll.add", "#{base}.hll", value_of(["x"]))
  copy.write("ts.add", "#{base}.ts", 1.5, {timestamp_ms: 5_i64})
  copy.write("bit.set", "#{base}.bits", 1_i64, {offset: 3_i64})
  copy.write("lease.acquire", "#{base}.lease", "me", {ttl_ms: 1_000_000_i64})
end

private OTHERS = {"batch", "flush", "call"}

# Requests for `op` below `base` that change something there, according to a copy without gates.
private def changing(op : String, base : String, random : Random, wanted : Int32 = 5) : Array(Request)
  writes = RandomWrites.new(random)
  child = RandomWrites.child(op) || "any"
  result = Array(Request).new
  200.times do
    break if result.size == wanted
    copy = SlotCopy.new(Objects::Classes::NONE).lead
    fill(copy, base)
    fence = copy.get("#{base}.lease.fence").as(Int64)
    path = child == "any" && random.next_bool ? "#{base}.#{%w[any any.a n fresh fresh.er].sample(random)}" : "#{base}.#{child}"
    path = "#{base}.any" if op == "persist"
    path = "#{base}.fresh" if op == "lease.acquire"
    request = writes.request(op, path, fence, "1-0")
    # Something that is over at once doesn't change anything.
    before = copy.state
    copy.send(request.by(copy.caller))
    result << request unless copy.state == before
  end
  result
end

# What a map has in the dump of a shard, in which each node is [TYPE, VERSION, EXPIRES_AT, IDLE_TTL, CONTENT].
private def children(node : Tremula::Value) : Hash(String, Tremula::Value)
  parts = node.as?(Array(Tremula::Value))
  parts && parts[0] == "map" ? parts[4].as(Hash(String, Tremula::Value)) : Hash(String, Tremula::Value).new
end

# Without those expiries that are restarted by an access.
private def steady(node : Tremula::Value) : Tremula::Value
  parts = node.as?(Array(Tremula::Value)) || return node
  return node unless parts.size == 5 && parts[0].is_a?(String)
  content = parts[4]
  content = content.transform_values { |child| steady(child).as(Tremula::Value) } if content.is_a?(Hash(String, Tremula::Value)) && parts[0] == "map"
  [parts[0], parts[1], parts[3] ? nil : parts[2], parts[3], content] of Tremula::Value
end

# As it is without a request, but not when that was.
private def expect_refused(copy : SlotCopy, request : Request, what : String) : Nil
  before, bytes, seq = copy.state, copy.slot.shard.used_bytes, copy.last_seq
  response = copy.send(request.by(copy.caller))
  fail "#{what} got through: #{request.op} #{request.path} #{request.value} #{request.opts} answered #{response}" unless response.is_a?(Tremula::ClientError) && response.code == "REFUSED"
  copy.state.should eq before
  copy.slot.shard.used_bytes.should eq bytes
  copy.last_seq.should eq seq
end

describe "Gates" do
  describe "and all operations that write" do
    it "leave none out" do
      # Whatever is new has to get into these specs.
      (Schema::WRITES - RandomWrites::OPS.to_set).should eq OTHERS.to_set
      # And into the guide.
      table = File.read("#{__DIR__}/../guides/GATES.md").partition("| Write | |")[2].partition("\n\n")[0]
      (Schema::WRITES - table.scan(/`([a-z_.]+)`/).map(&.[1]).to_set).should be_empty
    end

    {"orders.o" => "a field", "orders" => "the object itself"}.each do |base, what|
      it "see every way to change #{what}" do
        random = Random.new(1)
        RandomWrites::OPS.each do |op|
          # That nothing has expired yet isn't something to decide about.
          next if op == "touch"
          requests = changing(op, base, random)
          fail "no example of #{op} changes anything" if requests.empty?
          gate = Watcher.new("orders.*")
          copy = SlotCopy.new(classes(gate)).lead
          fill(copy, base)
          gate.strict = true
          requests.each do |request|
            # The fences are different, because the entry about the gates came first.
            fence = copy.get("#{base}.lease.fence")
            request = Request.new(op, request.path, op.in?("lease.renew", "lease.release") ? fence : request.value, request.opts)
            expect_refused(copy, request, op)
            expect_refused(copy, batch([request]), "#{op} in a batch")
            harmless = Request.new("set", "elsewhere.x", 1_i64)
            expect_refused(copy, batch([harmless, request]), "#{op} later in a batch")
          end
          copy.check_copies
        end
      end
    end

    it "see every way to change objects from above" do
      gate = Watcher.new("shops.*.orders.*")
      copy = SlotCopy.new(classes(gate)).lead
      copy.write("set", "shops.a.orders", value_of({"1" => {"x" => 1}, "2" => {"x" => 2}}), {ttl_ms: 1_000_000_i64})
      gate.clear.strict = true
      {
        {"set", 1_i64, nil}, {"set", value_of({"1" => {"x" => 1}}), nil}, {"set", value_of({} of String => Int32), nil},
        {"merge", value_of({"1" => {"x" => 5}}), nil}, {"merge", value_of({"3" => 5}), nil}, {"merge", 7_i64, nil},
        {"merge", value_of({} of String => Int32), {ttl_ms: 5_i64}},
        {"del", nil, nil}, {"expire", nil, {ttl_ms: 5_i64}}, {"expire", nil, {idle_ttl_ms: 5_i64}}, {"persist", nil, nil},
      }.each do |op, value, opts|
        request = Request.new(op, "shops.a.orders", value, SlotCopy.options(opts))
        expect_refused(copy, request, op)
        expect_refused(copy, batch([request]), "#{op} in a batch")
      end
      {"shops", "shops.a"}.each { |path| expect_refused(copy, Request.new("del", path), "del #{path}") }
      expect_refused(copy, Request.new("set", "shops", value_of({"b" => {"orders" => {"9" => 1}}})), "set shops")
      expect_refused(copy, Request.new("merge", "shops", value_of({"a" => {"orders" => {"1" => 1}}})), "merge shops")
      expect_refused(copy, Request.new("merge", "shops.b", value_of({"orders" => {"1" => 1}})), "merge shops.b")
      expect_refused(copy, Request.new("flush"), "flush")
      expect_refused(copy, Request.new("del", "."), "del .") rescue copy.refused("del", ".").should eq "REFUSED"

      # Only what is about something else is left alone.
      gate.clear
      copy.write("merge", "shops.a", value_of({"name" => "A", "orders" => {} of String => Int32}))
      copy.write("set", "shops.b", value_of({"name" => "B"}))
      copy.write("set", "shops.a.name", "a")
      gate.changes.should be_empty
    end

    it "see exactly those objects that have changed" do
      random = Random.new(7)
      writes = RandomWrites.new(random)
      gate = Watcher.new("a.*")
      copy = SlotCopy.new(classes(gate)).lead
      paths = %w[a a a.x a.y a.x.any a.x.n a.y.list a.x.set a.y.stream a.x.zset a.y.any.deep a.z.lease b b.x]
      seen = 0
      # Reading them would restart their idle expiries.
      objects = -> { children(children(copy.slot.shard.dump.as(Array(Tremula::Value))[2])["a"]?) }
      6_000.times do |i|
        copy.now += random.rand(3).milliseconds
        # So that nothing happens by itself during the write.
        copy.sweep
        before = objects.call
        gate.clear
        gate.strict = random.rand(4) == 0
        operations = Array.new(random.rand(1..3)) do
          path = paths.sample(random)
          op = random.rand(3) == 0 ? {"del", "set", "expire", "persist", "merge"}.sample(random) : RandomWrites::OPS.sample(random)
          writes.request(op, path)
        end
        request = operations.size == 1 ? operations[0] : batch(operations)
        state = copy.state
        response = copy.send(request.by(copy.caller))
        if response.is_a?(Tremula::ClientError)
          fail "round #{i}: #{response} has left something of #{operations.map { |op| {op.op, op.path, op.value, op.opts} }}" unless copy.state == state || operations.all?(&.path.try(&.starts_with?("b")))
          gate.changes.should_not be_empty if response.code == "REFUSED"
          next
        end
        after = objects.call
        changed = (before.keys | after.keys).select { |name| before[name]? != after[name]? }
        # Reaching something can give it more time, which nobody has to agree to.
        missed = changed.reject { |name| gate.changes.any?(&.[0].==(name)) || steady(before[name]?) == steady(after[name]?) }
        fail "round #{i}: nobody was asked about #{missed} for #{operations.map { |op| {op.op, op.path, op.value, op.opts} }}" unless missed.empty?
        seen += 1 unless changed.empty?
        gate.strict?.should be_false unless gate.changes.empty?
      end
      seen.should be > 500
      copy.check_copies
    end

    it "don't take the shortcut for simple writes" do
      gate = Watcher.new("orders.*")
      copy = SlotCopy.new(classes(gate)).lead
      copy.write("set", "other.x", 1_i64)
      {"orders.o.x", "orders.o", "orders"}.each do |path|
        {Request.new("set", path, 1_i64), Request.new("incr", path), Request.new("del", path), Request.new("stream.add", path, "x"),
         Request.new("set", path, value_of({"a" => 1})), Request.new("set", path, "text")}.each do |request|
          payload = Tremula::Wire::Codec.encode_request(request)
          dotted = Tremula::DottedPath.try_parse(path).not_nil!
          copy.slot.write_dotted(dotted, 1, Tremula::Wire::Codec.decode_raw_request(payload), payload, copy.now).accepted.should be_false
        end
      end
      payload = Tremula::Wire::Codec.encode_request(Request.new("set", "other.x", 2_i64))
      dotted = Tremula::DottedPath.try_parse("other.x").not_nil!
      copy.slot.write_dotted(dotted, 1, Tremula::Wire::Codec.decode_raw_request(payload), payload, copy.now).accepted.should be_true
      copy.get("other.x").should eq 2
    end

    it "judge what methods do, also to objects within theirs" do
      gate = Watcher.new("probe.*", "outer")
      inner = Watcher.new("probe.*.new.*", "inner")
      all = classes(gate, inner)
      all.add(Objects::ObjectClass.new(Objects::Pattern.new("probe.*"), PROBE))
      copy = SlotCopy.new(all).lead
      copy.write("set", "probe.a", value_of({"number" => 1, "lasting" => 1}))
      gate.clear
      copy.call("probe.a.change")
      gate.changes.should eq [{"a", "call", %w[a new.deep.er number map new.deep lasting]}]
      inner.changes.should eq [{"deep", "call", ["er", ""]}]
      copy.call("probe.a.noop")
      gate.changes.size.should eq 1

      copy.write("del", "probe.a.new")
      before = copy.state
      inner.strict = true
      copy.refusal("probe.a.change").should contain "gate inner"
      inner.strict = false
      gate.strict = true
      copy.refusal("probe.a.incr").should start_with "REFUSED strict"
      copy.state.should eq before
      copy.check_copies
    end
  end

  describe "with paths that are odd" do
    it "find the object by its real path" do
      gate = Watcher.new("orders.*")
      copy = SlotCopy.new(classes(gate)).lead
      copy.write("set", "orders.o.items", value_of([{"q" => 1}, {"q" => 2}]))
      gate.clear
      copy.write("set", "orders.o.items[0].q", 5_i64)
      copy.write("incr", "orders.o.items[-1].q")
      copy.write("set", %(orders["o"].x), 5_i64) rescue nil
      gate.changes.map(&.[2]).first(2).should eq [["items"], ["items"]]
      gate.changes.map(&.[0]).uniq!.should eq ["o"]
      # Paths that can't be written to are errors, with or without gates.
      gate.clear.strict = true
      before = copy.state
      {"orders.*", "orders.*.x", "orders..x", "orders.o[*]", "orders.o.items[*].q", "*", "*.o", "orders.o.items[0:1]", "orders[?(@.x)]"}.each do |path|
        {"set", "del", "incr"}.each { |op| copy.refused(op, path, op == "set" ? 1_i64 : nil).should_not be_nil }
      end
      copy.state.should eq before
    end

    it "aren't misled by keys that look like a path" do
      gate = Watcher.new("orders.*", authorizing: true)
      copy = SlotCopy.new(classes(gate)).lead
      copy.user = "ann"
      odd = ->(keys : Array(String), op : String, value : Tremula::Value) do
        plan = Pathological::Plan.from_segments(keys.map { |key| Pathological::KeySegment.new(key).as(Pathological::PathSegment) })
        copy.send(Tremula::Cluster::BinaryPath.resolve(Request.new(op, nil, value, plan_bytes: plan.to_bytes)).by(copy.caller))
      end
      odd.call(["orders", "o", "a.b"], "set", 1_i64)
      odd.call(["orders", "o.p"], "set", value_of({"x" => 1}))
      odd.call(["orders.o", "x"], "set", 1_i64)
      # The first is a field of `o`, which can only be told by naming what it is in. The last isn't an order.
      gate.changes.should eq [{"o", "set", [""]}, {"o.p", "set", [""]}]
      gate.accesses.should eq [{"o", "set", ""}, {"o.p", "set", ""}]
      copy.write("merge", "orders", value_of({"q.r" => {"x" => 1}}))
      gate.changes.last.should eq({"q.r", "merge", [""]})
      gate.strict = true
      odd.call(["orders", "o.p"], "del", nil).as(Tremula::ClientError).code.should eq "REFUSED"
      copy.check_copies
    end

    it "don't get confused by a map that has a key twice" do
      gate = Watcher.new("orders.*")
      copy = SlotCopy.new(classes(gate)).lead
      # {"o": {"x": 1}, "o": {"x": 2}} in CBOR
      payload = Bytes[0x83, 0x65, 0x6d, 0x65, 0x72, 0x67, 0x65, 0x66, 0x6f, 0x72, 0x64, 0x65, 0x72, 0x73,
        0xa2, 0x61, 0x6f, 0xa1, 0x61, 0x78, 0x01, 0x61, 0x6f, 0xa1, 0x61, 0x78, 0x02]
      begin
        copy.send(Tremula::Wire::Codec.decode_request(payload).by(copy.caller))
        # Whichever counts, it is what the gate has seen.
        gate.changes.size.should eq 1
      rescue Tremula::Wire::DecodeError
        copy.get("orders").should be_nil
      end
      copy.check_copies
    end
  end

  describe "that need to know who asks" do
    it "are told about everything a request does, before it is done" do
      gate = Watcher.new("orders.*", authorizing: true)
      copy = SlotCopy.new(classes(gate)).lead
      copy.user = "ann"
      copy.write("set", "orders.a", value_of({"n" => 1, "h" => 1}))
      copy.write("set", "orders.b.n", 1_i64)
      copy.write("hll.add", "orders.b.h", value_of(["x"]))
      gate.clear
      batch = [
        ["get", "orders.a.n"], ["incr", "orders.a.n"], ["hll.merge", "orders.b.h2", nil, {"sources" => ["orders.b.h"]}],
      ]
      copy.write("batch", nil, value_of(batch), {guards: value_of([{"path" => "orders.b.n", "op" => "exists"}])})
      gate.accesses.should eq [{"b", "get", "n"}, {"a", "get", "n"}, {"a", "incr", "n"}, {"b", "hll.merge", "h2"}, {"b", "get", "h"}]

      gate.clear.closed = true
      before = copy.state
      {"set", "del", "incr", "touch", "expire"}.each do |op|
        opts = {ttl_ms: 5_i64} if op == "expire"
        copy.refused(op, "orders.a.n", op == "set" ? 1_i64 : nil, opts).should eq "DENIED"
        copy.refused(op, "orders", op == "set" ? 1_i64 : nil, opts).should eq "DENIED"
      end
      # Even what would fail anyway doesn't tell what is there.
      copy.refused("list.push", "orders.a.n", value_of([1])).should eq "DENIED"
      copy.refused("set", "orders.new", 1_i64).should eq "DENIED"
      copy.refused("merge", "orders", value_of({"new" => 1})).should eq "DENIED"
      copy.refused("batch", nil, value_of([["get", "orders.a.n"]])).should eq "DENIED"
      copy.refused("batch", nil, value_of([["set", "x", 1]]), {guards: value_of([{"path" => "orders.a.n", "op" => "==", "value" => 1}])}).should eq "DENIED"
      copy.state.should eq before
      copy.refused("set", "others.new", 1_i64).should be_nil
    end

    it "judge objects that are only made by a write from above" do
      gate = Watcher.new("orders.*", authorizing: true)
      copy = SlotCopy.new(classes(gate)).lead
      copy.user = "ann"
      copy.write("set", "orders", value_of({"new" => {"x" => 1}}))
      gate.accesses.should eq [{"new", "set", ""}]
      copy.write("del", "orders")
      gate.closed = true
      copy.refused("set", "orders", value_of({"new" => {"x" => 1}})).should eq "DENIED"
      copy.get("orders").should be_nil
    end

    it "can compare the caller with the data" do
      copy = SlotCopy.new(keeper("rules")).lead
      copy.refused("set", "orders.1", value_of({"state" => "new", "owner" => "ann", "secret" => 7}), as: "ann").should be_nil
      copy.try("set", "orders.1.note", "hi", as: "bob").as(Tremula::ClientError).message.should eq "DENIED not-yours: 1 is not for bob (gate rules of orders.1)"
      copy.refused("set", "orders.1.note", "hi", as: 5_i64).should eq "DENIED"
      copy.refused("set", "orders.1.note", "hi", as: "ann").should be_nil
      # Taking it over isn't possible, either.
      copy.refused("set", "orders.1.owner", "bob", as: "bob").should eq "DENIED"
      copy.refused("batch", nil, value_of([["set", "orders.1.owner", "bob"], ["set", "orders.1.note", "mine"]]), as: "bob").should eq "DENIED"
      copy.refused("del", "orders", as: "bob").should eq "DENIED"

      copy.read("get", "orders.1.note", as: "bob").should eq "hi"
      copy.read("get", "orders.1.secret", as: "ann").should eq 7
      {"orders.1.secret", "orders.1", "orders", "orders[*].secret", "orders[*]", "orders.1[*]", "orders..secret", "orders..note", "orders.1..secret", "orders[*]..secret", "orders[?(@.secret == 7)].note", "orders.1.missing[?(@.secret == 7)]"}.each do |path|
        response = copy.read("get", path, as: "bob")
        fail "#{path} shows #{response}" unless response.is_a?(Tremula::ClientError) && response.code == "DENIED"
      end
      copy.read("get", "orders[*].note", as: "bob").should eq ["hi"]
      # Odd ways to write the same path.
      {"orders[\"1\"].secret", "orders['1'].secret", "[\"orders\"].1.secret"}.each do |path|
        response = copy.read("get", path, as: "bob")
        fail "#{path} shows #{response}" unless response.is_a?(Tremula::ClientError) && response.code.in?("DENIED", "INVALIDPATH")
      end
      {"children", "get_meta", "memory.usage", "exists", "type", "pttl", "hll.count"}.each do |op|
        copy.read(op, "orders.1.secret", as: "bob").as(Tremula::ClientError).code.should eq "DENIED"
      end
      # Who can't see all isn't told about whom that is.
      copy.read("get", "orders", as: "bob").as(Tremula::ClientError).message.not_nil!.should_not contain "orders.1"
      copy.read("get", "orders", as: "ann").as(Hash(String, Tremula::Value)).keys.should eq ["1"]
    end

    it "are asked about a call by the object that has the method, and not by its name" do
      outer, own, inner = Watcher.new("shop.*", "outer", authorizing: true), Watcher.new("shop.*.carts.*", "own", authorizing: true), Watcher.new("shop.*.carts.*.items.*", "inner", authorizing: true)
      all = classes(outer, own, inner)
      all.add(Objects::ObjectClass.new(Objects::Pattern.new("shop.*.carts.*"), PROBE))
      copy = SlotCopy.new(all).lead
      copy.write("set", "shop.a.carts.b.items", value_of({"c" => {"x" => 7}, "d" => {"x" => 8}}))
      copy.user = "ann"
      # This one has a method that is called like what the others are in.
      {"get", "items"}.each do |method|
        {outer, own, inner}.each(&.clear)
        answer = copy.try("call", "shop.a.carts.b.#{method}", value_of({"path" => "items.c.x"}))
        method == "get" ? answer.should(eq 7) : answer.as(Tremula::ClientError).message.not_nil!.should(contain "no-method")
        {outer.accesses, own.accesses, inner.accesses}.should eq({[{"a", "call", "carts.b.#{method}"}], [{"b", "call", method}], [] of {String, String, String}})
      end
      # It can return what this one would deny, but not change it.
      inner.closed = true
      copy.refused("get", "shop.a.carts.b.items.c.x").should eq "DENIED"
      copy.try("call", "shop.a.carts.b.get", value_of({"path" => "items.c.x"})).should eq 7
      copy.refused("call", "shop.a.carts.b.put", value_of({"path" => "items.c.x", "value" => 1})).should eq "DENIED"
      copy.write("call", "shop.a.carts.b.put", value_of({"path" => "other", "value" => 1}))
    end

    it "leave something out of what an index finds only if they deny it" do
      copy = SlotCopy.new(keeper("rules")).lead
      copy.engine.index_create("state", "orders", "state")
      {"a" => "ann", "b" => "bob"}.each { |name, owner| copy.write("set", "orders.#{name}", value_of({"state" => "new", "owner" => owner, "secret" => 1})) }
      query = ->(on : SlotCopy, user : String?) do
        request = Request.new("index.query", nil, "new", {"name" => "state".as(Tremula::Value)})
        request = request.by(SlotCopy.caller(nil, user)) unless user == "?"
        on.slot.read_part(Tremula::Commands::Dispatcher.new(on.engine), request, on.now)
      end
      query.call(copy, "ann").should eq ["orders.a"]
      query.call(copy, nil).as(Array(Tremula::Value)).size.should eq 2
      query.call(copy, "?").as(Tremula::ClientError).code.should eq "TRYAGAIN"

      # As a read of one of them would.
      copy.write("set", "orders.a.trigger", 1_i64)
      {Objects::Classes::NONE => "NOGATE", keeper("trap") => "GATEFAILED"}.each do |own, code|
        broken = SlotCopy.new(own)
        broken.lead(from: copy)
        broken.engine.index_create("state", "orders", "state")
        broken.plugins = (own.plugins.empty? ? copy : broken).plugins
        broken.attach(own) unless own.plugins.empty?
        broken.read("get", "orders.a", as: "ann").as(Tremula::ClientError).code.should eq code
        query.call(broken, "ann").as(Tremula::ClientError).code.should eq code
      end
    end

    it "aren't avoided by paths that don't say how deep they go" do
      gate = Watcher.new("a.*.b.*", authorizing: true)
      copy = SlotCopy.new(classes(gate)).lead
      copy.user = "ann"
      copy.write("set", "a.x.b.y", value_of({"secret" => 1, "deep" => {"secret" => 2}}))
      gate.closed = true
      {"a..secret", "a.x..secret", "a[*]..secret", "a..b.y.secret", "a..y", "a.x.b..deep", "a.x..b", "a[*].b[*].secret", "a.x[*].y.secret", "a[?(@.b)].b.y.secret"}.each do |path|
        response = copy.read("get", path)
        fail "#{path} shows #{response}" unless response.is_a?(Tremula::ClientError) && response.code == "DENIED"
      end
      copy.read("get", "b..secret").should_not be_a Tremula::ClientError
    end

    it "aren't asked about the application itself, which is only counted" do
      gate = Watcher.new("orders.*", authorizing: true)
      copy = SlotCopy.new(classes(gate)).lead
      copy.write("set", "orders", value_of({"a" => {"n" => 1}, "b" => {"n" => 1}}))
      copy.write("set", "other", 1_i64)
      gate.clear.closed = true
      # Its token doesn't matter.
      {nil, "somebody"}.each do |token|
        {
          {"get", "orders.a.n", nil} => 1, {"get", "orders", nil} => 1, {"get", "other", nil} => 0, {"set", "other", 1_i64} => 0,
          {"set", "orders.a.n", 2_i64} => 1, {"set", "orders", value_of({"c" => {"n" => 1}})} => 1, {"del", "orders.c", nil} => 1,
          {"batch", nil, value_of([["incr", "orders.a.n"], ["incr", "orders.b.n"]])} => 1,
        }.each do |(op, path, value), count|
          before = gate.unasked.get
          response = op == "get" ? copy.read(op, path, by: token) : copy.try(op, path, value, by: token)
          response.should_not be_a Tremula::ClientError
          (gate.unasked.get - before).should eq count
        end
      end
      gate.accesses.should be_empty
      # What it says about the result counts for everybody.
      gate.strict = true
      copy.refused("set", "orders.a.n", 5_i64).should eq "REFUSED"
      unasked = gate.unasked.get
      # Whoever has an identity is asked about, whatever that and the token are.
      {"ann", 7_i64, false, value_of({"id" => 1, "roles" => ["admin"]}), value_of([] of Int32), ""}.each do |user|
        copy.read("get", "orders.a.n", by: "somebody", as: user).as(Tremula::ClientError).code.should eq "DENIED"
        copy.refused("set", "orders.a.n", 5_i64, by: "somebody", as: user).should eq "DENIED"
        copy.refused("del", ".", as: user).should eq "DENIED"
      end
      gate.unasked.get.should eq unasked
    end

    it "don't stop the application if they fail, are missing, or would have too much to do" do
      copy = SlotCopy.new(keeper("trap")).lead
      copy.write("set", "orders.1.x", 1_i64)
      copy.send(Request.new("set", "orders.1.trigger", 1_i64).by(Request::Caller::INTERNAL))
      copy.read("get", "orders.1.x", as: "ann").as(Tremula::ClientError).code.should eq "GATEFAILED"
      copy.read("get", "orders.1.x").should eq 1
      # This one also checks changes.
      copy.refused("set", "orders.1.x", 1_i64).should eq "GATEFAILED"

      missing = SlotCopy.new(Objects::Classes::NONE).lead(from: copy)
      missing.read("get", "orders.1.x", as: "ann").as(Tremula::ClientError).code.should eq "NOGATE"
      missing.read("get", "orders.1.x").should eq 1
      missing.slot.gates.first.unasked.get.should eq 1
      missing.refused("set", "orders.1.x", 1_i64).should eq "NOGATE"

      gate = Watcher.new("orders.*", authorizing: true)
      copy = SlotCopy.new(classes(gate)).lead
      copy.send(Request.new("set", "orders", value_of((0..10_000).to_h { |i| {"o#{i}", 1} })).by(Request::Caller::INTERNAL))
      copy.read("get", "orders", as: "ann").as(Tremula::ClientError).code.should eq "GATELIMIT"
      copy.read("get", "orders").should_not be_a Tremula::ClientError
    end

    it "do nothing for a request if nobody has said who it is from" do
      gate = Watcher.new("orders.*", authorizing: true)
      copy = SlotCopy.new(classes(gate, Watcher.new("notes.*"))).lead
      copy.write("set", "orders.a", value_of({"n" => 1}))
      copy.write("set", "notes.a", 1_i64)
      before = copy.state
      unknown = [
        Request.new("set", "orders.a.n", 2_i64), Request.new("del", "."), Request.new("set", "notes.a", 2_i64),
        Request.new("batch", value: value_of([["set", "x", 1], ["get", "orders.a.n"]])),
        Request.new("batch", value: value_of([["set", "x", 1]]), opts: {"guards" => value_of([{"path" => "orders.a.n", "op" => "exists"}])} of String => Tremula::Value),
      ]
      unknown.each { |request| copy.send(request).as(Tremula::ClientError).code.should eq "TRYAGAIN" }
      {"orders.a.n", "orders", "."}.each do |path|
        copy.slot.read(Request.new("get", path), copy.now, Tremula::Cluster::Consistency::Outdated, 0_i64).response.as(Tremula::ClientError).code.should eq "TRYAGAIN"
      end
      copy.state.should eq before
      gate.accesses.should be_empty
      expect_raises(Tremula::Cluster::Slot::Ended) { copy.slot.visible_change("orders", "orders.a.n", Hash(String, Tremula::Value).new, Request::Caller::UNKNOWN, copy.now) }
      expect_raises(Tremula::ClientError, "TRYAGAIN") { copy.slot.admit_follower("orders.a", "watch", Request::Caller::UNKNOWN, copy.now) }
      # It is nothing to them.
      copy.send(Request.new("set", "others", 2_i64)).should be_true
    end

    it "never allow more than there was" do
      gate = Watcher.new("orders.*", authorizing: true)
      other = Watcher.new("orders.*", "other", authorizing: true)
      copy = SlotCopy.new(classes(gate, other)).lead
      copy.user = "ann"
      other.closed = true
      copy.refused("set", "orders.1", 1_i64).should eq "DENIED"
      other.closed, other.strict = false, true
      copy.try("set", "orders.1", 1_i64).as(Tremula::ClientError).message.not_nil!.should contain "gate other"
      # All of them are asked in their order, up to the first that says no.
      gate.clear.strict = true
      other.clear
      copy.try("set", "orders.1", 1_i64).as(Tremula::ClientError).message.not_nil!.should contain "gate watcher"
      other.changes.should be_empty
    end
  end

  describe "that judge changes" do
    it "compare with what was before" do
      copy = SlotCopy.new(keeper("rules")).lead
      copy.refused("set", "orders.1", value_of({"state" => "paid"})).should eq "REFUSED"
      copy.write("set", "orders.1", value_of({"state" => "new"}))
      copy.refused("set", "orders.1.state", "sent").should eq "REFUSED"
      copy.refused("del", "orders.1.state").should eq "REFUSED"
      copy.write("set", "orders.1.state", "paid")
      copy.write("set", "orders.1.state", "sent")
      {"orders.1", "orders", "."}.each { |path| copy.refused("del", path).should eq "REFUSED" }
      # A batch counts as one change, whatever happens within it.
      copy.write("set", "orders.2", value_of({"state" => "new"}))
      copy.write("batch", nil, value_of([["del", "orders.2"], ["set", "orders.2.state", "wrong"], ["set", "orders.2.state", "paid"]]))
      copy.refused("batch", nil, value_of([["set", "orders.2.state", "sent"], ["set", "orders.2.state", "new"]])).should eq "REFUSED"
      copy.get("orders.2.state").should eq "paid"
      copy.check_copies
    end

    it "know whether they have accepted what was before" do
      copy = SlotCopy.new(keeper("accepted")).lead
      known = ->(object : String) { copy.try("set", "orders.#{object}.ask", 1_i64).as(Tremula::ClientError).message.not_nil!.includes?("accepted: true") }
      # Nobody knows yet that it matters.
      known.call("1").should be_false
      copy.write("set", "orders.1", value_of({"a" => 1, "b" => {"c" => 1}, "list" => [1, 2]}))
      # What was refused doesn't change that, and neither does another object, or reading.
      3.times { known.call("1").should be_true }
      known.call("2").should be_false
      copy.write("set", "orders.2.a", 1_i64)
      copy.read("get", "orders.1")
      {"1", "2"}.each { |object| known.call(object).should be_true }

      # Everything that is accepted counts, including what came from above.
      copy.write("incr", "orders.1.a")
      known.call("1").should be_true
      copy.write("set", "orders", value_of({"1" => {"a" => 1, "list" => [1, 2]}, "3" => {"a" => 1}}))
      {"1", "3"}.each { |object| known.call(object).should be_true }
      copy.write("del", "orders.3")
      known.call("3").should be_false

      # Gates aren't asked about these.
      copy.send(Request.new("del", "orders.1.b").by(Request::Caller::INTERNAL))
      known.call("1").should be_true
      copy.send(Request.new("del", "orders.1.a").by(Request::Caller::INTERNAL))
      known.call("1").should be_false
      {"orders.1.x", "orders.1.list[0]"}.each do |path|
        copy.write("set", path, 1_i64)
        copy.write("expire", path, nil, {ttl_ms: 10_i64})
        known.call("1").should be_true
        copy.after(20.milliseconds)
        known.call("1").should be_false
        copy.sweep
        known.call("1").should be_false
      end

      # Another primary, or this one after it has lost the slot, starts from nothing.
      copy.write("set", "orders.1.a", 1_i64)
      known.call("1").should be_true
      copy.slot.follow(2_i64)
      copy.slot.take_over(3_i64)
      copy.slot.replicas(Array(String).new, Array(String).new)
      known.call("1").should be_false
      copy.write("set", "orders.1.a", 1_i64)
      known.call("1").should be_true
    end

    it "know that something has expired that had more time than its idle expiry gives it" do
      copy = SlotCopy.new(keeper("accepted")).lead
      known = -> { copy.try("set", "orders.1.ask", 1_i64).as(Tremula::ClientError).message.not_nil!.includes?("accepted: true") }
      copy.write("set", "orders.1", value_of({"n" => 1}))
      copy.write("set", "orders.1.k", 1_i64, {idle_ttl_ms: 1_000_i64})
      copy.write("merge", "orders.1.k", 2_i64, {ttl_ms: 100_000_i64})
      copy.after(2.seconds).sweep
      copy.write("incr", "orders.1.n")
      copy.write("incr", "orders.1.n")
      # Being used doesn't take away any of that time.
      copy.write("touch", "orders.1.k")
      copy.engine.pttl("orders.1.k", copy.now).should eq 98_000
      known.call.should be_true
      copy.after(97_500.milliseconds)
      copy.write("touch", "orders.1.k")
      copy.engine.pttl("orders.1.k", copy.now).should eq 1_000
      copy.after(900.milliseconds)
      copy.slot.shard.peek(copy.engine.parse_path("orders.1.k"), copy.now).should eq 2
      copy.after(1.second)
      copy.get("orders.1").should eq value_of({"n" => 3})
      known.call.should be_false
      copy.check_copies
    end

    it "know that something has expired in a list, wherever that has moved" do
      copy = SlotCopy.new(keeper("accepted")).lead
      known = -> { copy.try("set", "orders.1.ask", 1_i64).as(Tremula::ClientError).message.not_nil!.includes?("accepted: true") }
      accept = -> { copy.write("incr", "orders.1.n"); known.call }
      prepare = -> do
        copy.write("set", "orders.1", value_of({"list" => [1, {"a" => 1}, 3]}))
        accept.call
        accept.call.should be_true
      end
      over = ->(time : Time::Span) do
        before = copy.get("orders.1")
        copy.after(time).sweep
        copy.get("orders.1").should_not eq before
        known.call.should be_false
      end
      prepare.call
      copy.write("expire", "orders.1.list[0]", nil, {ttl_ms: 10_i64})
      copy.write("list.push", "orders.1.list", value_of([0]), {left: true})
      known.call.should be_true
      over.call(20.milliseconds)
      # Once all of it is over, it counts again.
      copy.after(20.milliseconds)
      accept.call
      accept.call.should be_true

      prepare.call
      copy.write("set", "orders.1.list[1].b", 1_i64, {ttl_ms: 10_i64})
      copy.write("list.pop", "orders.1.list", nil, {left: true})
      over.call(20.milliseconds)

      # It gets more time where it is now, but the reminder is for where it was.
      prepare.call
      copy.write("expire", "orders.1.list[0]", nil, {ttl_ms: 10_i64})
      copy.write("list.push", "orders.1.list", value_of([0]), {left: true})
      copy.write("expire", "orders.1.list[1]", nil, {ttl_ms: 1_000_i64})
      copy.after(20.milliseconds).sweep
      copy.write("incr", "orders.1.n")
      over.call(2.seconds)

      # Pushed and moved by the same write.
      prepare.call
      copy.write("batch", nil, value_of([["expire", "orders.1.list[0]", nil, {"ttl_ms" => 10}], ["list.push", "orders.1.list", [0], {"left" => true}]]))
      over.call(20.milliseconds)
    end

    it "know what they need to know" do
      copy = SlotCopy.new(keeper("echo", report: true)).lead
      copy.write("set", "orders.1.x", 1_i64)
      copy = SlotCopy.new(Objects::Classes::NONE).lead(from: copy).attach(keeper("echo"))
      copy.try("batch", nil, value_of([["incr", "orders.1.x"], ["set", "orders.1.y.z", 1]]), as: "ann").as(Tremula::ClientError).message
        .should eq "REFUSED echo: 1 batch [x,y.z] by ann: x was 1, is 2, now true, id 32 (gate echo of orders.1)"
      copy.try("del", "orders").as(Tremula::ClientError).message.not_nil!.should start_with "REFUSED echo: 1 del [] by nobody: x was 1, is nothing"
    end

    it "can find out what a value doesn't tell" do
      copy = SlotCopy.new(Objects::Classes::NONE).lead
      fill(copy, "orders.1")
      copy.write("persist", "orders.1.any")
      copy.write("del", "orders.1.lease")
      copy.write("set", "orders.1.at", Time.utc(2030, 1, 1))
      copy.write("merge", "orders.1", value_of({"my log.x" => 1}))
      copy.write("set", "orders.1.items", value_of([1, {"a" => 1}]))
      copy.write("stream.add", "orders.1.items[1].log", "x")
      copy.write("expire", "orders.1.any.b", nil, {ttl_ms: 5_000_i64})
      copy.write("expire", "orders.1", nil, {idle_ttl_ms: 9_000_i64})
      gate = SlotCopy.new(keeper("describe")).lead(from: copy)
      problem = gate.try("set", "orders.1.n", 6_i64).as(Tremula::ClientError).message.not_nil!
      before, after = problem.lchop("REFUSED describe: ").rchop(" (gate describe of orders.1)").split(" -> ")
      fields, details = before.split(" | ")
      fields.should eq "any:map:2:9000 at:timestamp:0:9000 bits:bytes:1:9000 bloom:bloom:#{copy.read("bloom.info", "orders.1.bloom").as(Hash(String, Tremula::Value)) && fields[/bloom:bloom:(\d+)/, 1]}:9000 " \
                       "flag:boolean:0:9000 hll:hll:#{fields[/hll:hll:(\d+)/, 1]}:9000 items:list:2:9000 list:list:3:9000 n:integer:0:9000 set:set:4:9000 stream:stream:2:9000 ts:ts:1:9000 zset:zset:2:9000"
      details.should eq ":map:9000 any/b:string:5000 at:timestamp:-1 bloom:bloom:-1 hll:hll:-1 items/1/log:stream:-1 set:set:-1 stream:stream:-1 ts:ts:-1 zset:zset:-1"
      after.should eq before
      # Something with an expiry whose key can't be part of a path.
      gate.try("merge", "orders.2", value_of({"my field" => 1}), {ttl_ms: 5_000_i64}).as(Tremula::ClientError).message.not_nil!.should contain "->  | :map:5000 (gate"
      gate.try("del", "orders.1").as(Tremula::ClientError).message.not_nil!.should end_with "->  |  (gate describe of orders.1)"
    end

    it "can forbid that something expires, by itself or with what it is in" do
      copy = SlotCopy.new(keeper("lasting", "shops.*.orders.*")).lead
      copy.write("set", "shops.a.orders.1.x", 1_i64)
      {"shops", "shops.a", "shops.a.orders", "shops.a.orders.1"}.each do |path|
        copy.refused("expire", path, nil, {ttl_ms: 1_000_i64}).should eq "REFUSED"
        copy.refused("expire", path, nil, {idle_ttl_ms: 1_000_i64}).should eq "REFUSED"
        copy.refused("merge", path, value_of({"y" => 1}), {ttl_ms: 1_000_i64}).should eq "REFUSED"
      end
      copy.write("expire", "shops.a.orders.1.x", nil, {ttl_ms: 1_000_i64})
      copy.refused("set", "shops.b.orders.1", 1_i64, {ttl_ms: 1_000_i64}).should eq "REFUSED"
      copy.write("set", "shops.c", value_of({} of String => Int32), {ttl_ms: 1_000_i64})
      copy.refused("set", "shops.c.orders.1", 1_i64).should eq "REFUSED"
    end

    it "keep subscribers and indexes from seeing what is undone" do
      gate = Watcher.new("orders.*")
      copy = SlotCopy.new(classes(gate)).lead
      events = Channel(Tremula::Value).new(10)
      copy.broker.subscribe_watch(".", 1_u64) { |event| events.send(event) }
      copy.engine.index_create("by_state", "orders", "state", copy.now)
      copy.write("set", "orders.1", value_of({"state" => "new"}))
      events.receive.as(Hash(String, Tremula::Value))["path"].should eq "orders.1"
      gate.strict = true
      copy.refused("set", "orders.1.state", "paid").should eq "REFUSED"
      copy.refused("batch", nil, value_of([["set", "orders.1.state", "paid"]])).should eq "REFUSED"
      copy.refused("del", "orders").should eq "REFUSED"
      gate.strict = false
      copy.engine.index_query("by_state", "paid", now: copy.now).should eq Array(Tremula::Value).new
      copy.engine.index_query("by_state", "new", now: copy.now).should eq ["orders.1"] of Tremula::Value
      copy.write("batch", nil, value_of([["set", "orders.1.state", "paid"]]))
      events.receive.as(Hash(String, Tremula::Value))["path"].should eq "orders.1.state"
    end
  end

  describe "that don't work" do
    {"trap", "spin", "linger", "hoard", "sleep"}.each do |mode|
      it "refuse (#{mode})" do
        copy = SlotCopy.new(keeper(mode)).lead
        copy.write("set", "orders.1.x", 1_i64)
        2.times do
          started = Time.instant
          error = copy.try("set", "orders.1.trigger", 1_i64).as(Tremula::ClientError)
          error.message.not_nil!.should start_with "GATEFAILED Gate #{mode} of orders.* failed"
          (Time.instant - started).should be < 2.seconds
          copy.get("orders.1").should eq value_of({"x" => 1})
          # What is wrong with one object doesn't matter to the others.
          copy.write("set", "orders.2.x", 1_i64)
        end
        # In report mode, it is let through, so that reading can fail.
        lax = SlotCopy.new(keeper(mode, report: true)).lead
        lax.write("set", "orders.1.trigger", 1_i64)
        copy = SlotCopy.new(Objects::Classes::NONE).lead(from: lax).attach(keeper(mode))
        copy.read("get", "orders.1.trigger", as: "ann").as(Tremula::ClientError).code.should eq "GATEFAILED"
        copy.check_copies
      end
    end

    it "can't change anything themselves, or get at the network" do
      copy = SlotCopy.new(keeper("meddle")).lead
      copy.try("set", "orders.1.trigger", 1_i64).as(Tremula::ClientError).message.not_nil!.should start_with "REFUSED read-only"
      copy = SlotCopy.new(keeper("network")).lead
      copy.try("set", "orders.1.trigger", 1_i64).as(Tremula::ClientError).message.not_nil!.should start_with "REFUSED no-network: Permission denied"
    end

    it "don't start with settings that they can't use" do
      expect_raises(Objects::Failure, "there is no mode") { Objects::ObjectClass.new(Objects::Pattern.new("a.*"), GATEKEEPER, LIMITS, "x", "nonsense".to_slice) }
      expect_raises(Objects::Failure, "it takes no settings") { Objects::ObjectClass.new(Objects::Pattern.new("a.*"), PROBE, LIMITS, "x", "nonsense".to_slice) }
    end

    it "are limited by what they do, not by how long that takes" do
      copy = SlotCopy.new(keeper("hog")).lead
      copy.write("set", "orders.1.many", value_of((1..1_000).to_h { |i| {"n#{i}", i} }))
      steps = Hash(String, Array(Int32)).new { |hash, key| hash[key] = Array(Int32).new }
      3.times do
        {"exists", "exists many.n1", "before.exists"}.each do |what|
          Objects::Invocation.steps = 0
          copy.refused("set", "orders.1.trigger", what).should eq "GATEFAILED"
          steps[what] << Objects::Invocation.steps
        end
      end
      steps.each_value { |counts| counts.uniq.size.should eq 1 }
      # Of the 2 million that `LIMITS` allows.
      steps["exists"][0].should be_close(15_000, 10_000)
      # What costs more ends sooner.
      (steps["before.exists"][0] < steps["exists"][0]).should be_true

      begin
        Objects::Invocation.stall = 400.milliseconds
        copy = SlotCopy.new(keeper("name")).lead
        copy.write("set", "orders.1", value_of({"name" => "a"}))
        sleeper = SlotCopy.new(keeper("accepted")).lead
        # All of them together take longer than a second.
        sleeper.write("batch", nil, value_of((1..4).map { |i| ["set", "orders.#{i}.x", 1] }))
      ensure
        Objects::Invocation.stall = Time::Span.zero
      end
    end

    it "pay for expensive functions" do
      copy = SlotCopy.new(keeper("hog")).lead
      copy.write("set", "orders.1.many", value_of((1..10_000).to_h { |i| {"n#{i}", {"a" => i}} }))
      copy.write("set", "orders.1.text", "x" * 500_000)
      {"get", "children many", "details", "size many", "get text", "before.get", "random", "clock", "random-id", "print", "set"}.each do |what|
        # Without that, some of these would take minutes.
        Time.measure { copy.refused("set", "orders.1.trigger", what).should eq "GATEFAILED" }.should be < 2.seconds
      end
    end

    it "pay for what is large before it is copied" do
      copy = SlotCopy.new(keeper("hog", limits: Objects::Limits.new(instructions: 10_000_000_u64))).lead
      long = Hash(String, Tremula::Value).new
      4.times { |i| long["k#{i}" + "x" * 1_000_000] = value_of({"at" => Time.utc(2030, 1, 1)}) }
      copy.write("set", "orders.1.long", long)
      copied = ->(work : ->) do
        before = GC.stats.total_bytes
        work.call
        GC.stats.total_bytes - before
      end
      {"get long", "children long", "details long"}.each do |what|
        copied.call(-> { copy.refused("set", "orders.1.trigger", what).should eq "GATEFAILED" }).should be < 60_000_000
      end

      all = Objects::Classes.new
      all.add(Objects::ObjectClass.new(Objects::Pattern.new("probe.*"), PROBE, Objects::Limits.new(instructions: 10_000_000_u64)))
      copy = SlotCopy.new(all).lead
      copy.write("set", "probe.a.text", "text")
      {"not a path", "text.in", "x" * 1_000_000 + " "}.each do |path|
        copied.call(-> { copy.refused("call", "probe.a.hog", {"what" => "set", "path" => path, "value" => "x" * 4_000_000}.transform_values(&.as(Tremula::Value))).should eq "FAILED" }).should be < 100_000_000
      end
    end

    it "pay for text that nobody has read, because the path is wrong" do
      all = Objects::Classes.new
      all.add(Objects::ObjectClass.new(Objects::Pattern.new("probe.*"), PROBE, Objects::Limits.new(instructions: 10_000_000_u64)))
      copy = SlotCopy.new(all).lead
      copy.write("set", "probe.a.text", "text")
      {"not a path", "text.in"}.each do |path|
        Objects::Invocation.steps = 0
        copy.refused("call", "probe.a.hog", {"what" => "set", "path" => path, "value" => "x" * 4_000_000}.transform_values(&.as(Tremula::Value))).should eq "FAILED"
        Objects::Invocation.steps.should be_close(2, 1)
      end
    end

    it "look back once for all of a write, however many objects aren't there" do
      copy = SlotCopy.new(classes(Watcher.new("orders.*", "a"), Watcher.new("orders.*", "b"))).lead
      operations = [["set.add", "orders.1.set", (0...20_000).to_a], ["del", "orders"], ["set", "orders.2.x", 1]].map { |operation| value_of(operation) }
      3_000.times { |i| operations << value_of(["del", "orders.none#{i}"]) << value_of(["del", "orders.none#{i}.x"]) }
      Tremula::Shard.went_back = 0
      copy.write("batch", nil, operations.map(&.as(Tremula::Value)))
      Tremula::Shard.went_back.should be <= 4
      copy.slot.gates.map(&.asked.get).should eq [1, 1]
    end

    it "don't take back everything for each object" do
      copy = SlotCopy.new(keeper("rules")).lead
      copy.user = "ann"
      {
        (0...4_000).map { |i| ["set", "orders.n#{i}", {"owner" => "ann", "state" => "new"}] },
        (0...4_000).map { |i| ["set", "orders.n#{i}.state", "paid"] },
      }.each do |operations|
        Tremula::Shard.went_back = 0
        copy.write("batch", nil, value_of(operations))
        Tremula::Shard.went_back.should be <= 2
      end
      # What they see is still what was there.
      operations = (0...100).map { |i| ["set", "orders.n#{i}.state", i == 70 ? "new" : "sent"] }
      copy.try("batch", nil, value_of(operations)).as(Tremula::ClientError).message.not_nil!.should contain "orders.n70)"
      copy.get("orders.n1.state").should eq "paid"
      copy.check_copies
    end

    it "don't take back everything because of something that isn't above the objects" do
      copy = SlotCopy.new(keeper("rules", "o.*.items.*")).lead
      copy.user = "ann"
      copy.write("set", "o.x.meta", 5_i64)
      copy.write("set", "o.y", 5_i64)
      Tremula::Shard.went_back = 0
      # What `o.y` was before has nothing to do with `o.x`, either.
      changed = [["merge", "o.x.meta", {"a" => 1}], ["merge", "o.y", {"items" => {"n" => {"owner" => "ann", "state" => "new"}}}]].map { |operation| value_of(operation) }
      items = (0...2_000).map { |i| value_of(["set", "o.x.items.n#{i}", {"owner" => "ann", "state" => "new"}]) }
      copy.write("batch", nil, value_of(changed + items))
      Tremula::Shard.went_back.should be <= 4
      copy.check_copies
    end

    it "have a limit for looking around, too" do
      copy = SlotCopy.new(classes(Watcher.new("orders.*"))).lead
      copy.write("set", "orders", value_of((0...5_000).to_h { |i| {"o#{i}", 1} }))
      # Only what comes last matters, but all of these have to be looked for in the same map.
      pairs = Array(Tremula::Value).new(1_500) { |i| value_of(["merge", "orders", {"n#{i}" => 1}, {"ttl_ms" => 1_000_000}]) }
      copy.write("batch", nil, pairs.first(50))
      copy.user = "ann"
      gate = Watcher.new("orders.*", authorizing: true)
      copy.attach(classes(gate))
      copy.refused("batch", nil, pairs).should eq "GATELIMIT"
      # The limit is reached long before each has been looked at 1500 times.
      gate.asked.get.should be < 1_000_000
    end

    it "have a limit for all of them together" do
      copy = SlotCopy.new(keeper("hog", limits: Objects::Limits.new(instructions: 200_000_000_u64), report: true)).lead
      error = copy.try("batch", nil, value_of((1..4).map { |i| ["set", "orders.#{i}.trigger", "exists"] }))
      # Those that only report don't refuse that either.
      error.should_not be_a Tremula::ClientError
      gate = copy.slot.gates[0]
      {gate.asked.get, gate.failed.get}.should eq({3, 4})

      copy = SlotCopy.new(classes(Greedy.new("orders.*", "greedy"))).lead
      copy.write("batch", nil, value_of((1..49).map { |i| ["set", "orders.#{i}.x", 1] }))
      error = copy.try("batch", nil, value_of((1..51).map { |i| ["set", "orders.#{i}.x", 2] })).as(Tremula::ClientError)
      error.message.not_nil!.should start_with "GATELIMIT The gates have too much to do"
      copy.get("orders.1.x").should eq 1_i64
    end

    it "refuse if there is too much to look at" do
      gate = Watcher.new("orders.*", authorizing: true)
      copy = SlotCopy.new(classes(gate)).lead
      copy.user = "ann"
      many = Hash(String, Tremula::Value).new
      10_001.times { |i| many["o#{i}"] = 1_i64 }
      copy.refused("set", "orders", many).should eq "GATELIMIT"
      copy.get("orders").should be_nil
      many.keys.each_slice(5_001) { |names| copy.write("merge", "orders", many.select(names).as(Tremula::Value)) }
      copy.refused("del", "orders").should eq "GATELIMIT"
      copy.read("get", "orders").as(Tremula::ClientError).code.should eq "GATELIMIT"
      copy.write("del", "orders.o1")
      copy.write("del", "orders.o2")
      copy.write("del", "orders")
      gate.failed.get.should eq 3
    end
  end

  describe "on nodes that differ" do
    it "are missed by those that don't have them" do
      gate = Watcher.new("orders.*", authorizing: true)
      copy = SlotCopy.new(classes(gate)).lead
      copy.user = "ann"
      copy.write("set", "orders.1.x", 1_i64)
      copy.last_seq.should eq 1
      copy.check_copies

      # It has the data, and can become the primary, but can't be sure about anything.
      bare = SlotCopy.new(Objects::Classes::NONE).lead(2, from: copy)
      bare.get("orders.1.x").should eq 1
      error = bare.try("set", "orders.1.x", 2_i64).as(Tremula::ClientError)
      error.message.should eq "NOGATE Gate watcher of orders.* is missing on this node, so this can't be checked"
      bare.refused("del", "orders").should eq "NOGATE"
      bare.refused("batch", nil, value_of([["set", "orders.1.x", 1]])).should eq "NOGATE"
      bare.read("get", "orders.1.x", as: "ann").as(Tremula::ClientError).code.should eq "NOGATE"
      bare.write("set", "others.1", 1_i64)
      bare.slot.gates.map(&.name).should eq ["watcher"]

      # The next one has it again.
      SlotCopy.new(classes(gate)).lead(3, from: bare).refused("set", "orders.1.x", 3_i64).should be_nil
    end

    it "can be detached, or only report" do
      copy = SlotCopy.new(classes(Watcher.new("orders.*"))).lead
      copy.write("set", "orders.1.x", 1_i64)
      later = SlotCopy.new(Objects::Classes::NONE).lead(2, from: copy).attach(Objects::Classes::NONE)
      later.write("set", "orders.1.x", 2_i64)
      SlotCopy.new(Objects::Classes::NONE).lead(3, from: later).write("set", "orders.1.x", 3_i64)

      gate = Watcher.new("orders.*", report: true)
      reporting = SlotCopy.new(Objects::Classes::NONE).lead(2, from: copy).attach(classes(gate))
      gate.strict = true
      reporting.write("set", "orders.1.x", 2_i64)
      {gate.asked.get, gate.refused.get, gate.failed.get}.should eq({1, 1, 0})
      SlotCopy.new(Objects::Classes::NONE).lead(3, from: reporting).write("set", "orders.1.x", 3_i64)
    end

    it "are asked in the order of the cluster, and only in the version that it has" do
      first = classes(Watcher.new("orders.*"), Watcher.new("orders.*", "second"))
      known = first.plugins
      known.map(&.key).should eq [{"orders.*", "watcher"}, {"orders.*", "second"}]
      known.map { |plugin| Objects::Plugin.from_value(plugin.to_value) }.should eq known
      known.map(&.digest).uniq!.size.should eq 2
      other = classes(Watcher.new("orders.*", "second"), Watcher.new("orders.*"), Watcher.new("orders.*", "third"))
      other.arrange(known).gates.map(&.name).should eq ["watcher", "second"]
      changed = classes(Watcher.new("orders.*"), Watcher.new("orders.*", "second", report: true))
      changed.plugins[1].digest.should_not eq known[1].digest
      changed.arrange(known).gates.map { |gate| {gate.name, gate.class} }.should eq [{"second", Objects::MissingGate}, {"watcher", Watcher}]
      changed.arrange(known).missing.should eq [known[1]]
      # Nothing about them is written to the log.
      SlotCopy.new(first).lead.tap { |copy| 3.times { copy.sweep } }.last_seq.should eq 0
    end

    it "say what exactly is attached" do
      all = keeper("rules")
      plugin = all.plugins[0]
      plugin.component.not_nil!.should match /\A[0-9a-f]{64}\z/
      plugin.settings.not_nil!.should match /\A[0-9a-f]{64}\z/
      plugin.checks?.should be_true
      keeper("accept").plugins[0].component.should eq plugin.component
      keeper("accept").plugins[0].settings.should_not eq plugin.settings
      methods = classes(Objects::MethodsGate.new(Objects::Pattern.new("orders.*"))).plugins[0]
      {methods.component, methods.settings, methods.required?}.should eq({nil, nil, true})
    end

    it "can't be read if there is anything new about them" do
      value = keeper("rules").plugins[0].to_value.as(Hash(String, Tremula::Value))
      {
        value.merge(SlotCopy.map(network: true)) => "network",
        value.merge(SlotCopy.map(mode: "shadow")) => "shadow",
        value.merge(Hash(String, Tremula::Value){"interfaces" => ["change-gate".as(Tremula::Value), "audit".as(Tremula::Value)]}) => "audit",
      }.each { |raw, name| expect_raises(Tremula::Storage::FormatError, name) { Objects::Plugin.from_value(raw) } }
    end
  end

  describe "and what happens by itself" do
    it "don't keep anything from expiring or being evicted, but tell about it" do
      gate = Watcher.new("orders.*", authorizing: true)
      copy = SlotCopy.new(classes(gate)).lead
      copy.user = "ann"
      copy.write("set", "orders.1", value_of({"a" => 1, "b" => 2}))
      copy.write("expire", "orders.1.a", nil, {ttl_ms: 1_000_i64})
      gate.clear.strict = gate.closed = true
      copy.after(2.seconds).sweep
      copy.get("orders.1").should eq value_of({"b" => 2})
      copy.send(Request.new("del", "orders").by(Caller::INTERNAL)).should eq 1
      gate.changes.should be_empty
      gate.accesses.should be_empty
      copy.check_copies
    end

    it "only report what the handlers of a class do" do
      gate = Watcher.new("probe.*")
      all = classes(gate)
      all.add(Objects::ObjectClass.new(Objects::Pattern.new("probe.*"), PROBE))
      copy = SlotCopy.new(all).lead
      copy.write("set", "probe.a.x", 7_i64, {ttl_ms: 1_000_i64})
      gate.clear.strict = true
      copy.after(2.seconds).sweep
      copy.get("probe.a.log.x").should eq 7
      gate.changes.map(&.[1]).should eq ["expired"]
      gate.refused.get.should eq 1
      copy.check_copies
    end
  end

  it "judge writes again that come back after a split" do
    all = keeper("rules")
    first = SlotCopy.new(all).lead
    first.write("set", "orders.1", value_of({"state" => "new"}))
    first.write("set", "orders.2", value_of({"state" => "new"}))
    common = first.last_seq
    second = SlotCopy.new(all).lead(2, from: first)
    # Each side goes on by itself.
    first.write("set", "orders.1.state", "paid")
    first.write("set", "orders.1.state", "sent")
    first.write("set", "orders.2.note", "hello", as: "ann")
    first.write("set", "orders.3", value_of({"state" => "new", "owner" => "bob"}), as: "bob")
    second.write("set", "orders.2.state", "paid")
    second.write("batch", nil, value_of([["set", "orders.1.state", "paid"], ["set", "orders.1.by", "second"]]))
    second.write("del", "orders.1")
    lost = first.slot.log.after(common).not_nil!
    result = second.slot.salvage(lost, second.now, lost.last.seq)
    result.applied.should eq 4
    # The first two are about an order that is gone.
    result.conflicts.should eq 2
    second.get("orders.1").should be_nil
    second.get("orders.2").should eq value_of({"state" => "paid", "note" => "hello"})
    # Nobody asks again whether bob was allowed to do that.
    second.get("orders.3.owner").should eq "bob"
    # They are dealt with, so they don't come back.
    second.slot.salvage(lost, second.now, lost.last.seq).applied.should eq 0
    second.check_copies
  end

  it "refuse writes from a split that no longer fit, and count them" do
    all = keeper("rules")
    first = SlotCopy.new(all).lead
    first.write("set", "orders.1", value_of({"state" => "new"}))
    common = first.last_seq
    second = SlotCopy.new(all).lead(2, from: first)
    first.write("merge", "orders.1", value_of({"state" => "paid", "a" => 1}))
    first.write("merge", "orders.1", value_of({"state" => "sent", "b" => 1}))
    lost = first.slot.log.after(common).not_nil!
    # The second one alone would skip a state.
    result = second.slot.salvage(lost.last(1), second.now, lost.last.seq)
    result.conflicts.should eq 1
    second.get("orders.1.state").should eq "new"
    second.check_copies
  end

  it "look at what is there already" do
    lax = SlotCopy.new(Objects::Classes::NONE).lead
    25.times { |i| lax.write("set", "orders.o#{i}", value_of(i % 5 == 0 ? {"trigger" => 1} : {"x" => 1})) }
    # A new instance after each trap can take a while on a busy machine.
    copy = SlotCopy.new(keeper("trap")).lead(from: lax)
    before = copy.state
    first = copy.slot.inspect_objects(".", nil, 10, 1, copy.now)
    {first.checked, first.refused, first.last}.should eq({10, 0, "orders.o17"})
    first.problems.size.should eq 1
    second = copy.slot.inspect_objects("orders", first.last, 100, 100, copy.now)
    {first.checked + second.checked, first.failed + second.failed, second.last}.should eq({25, 5, nil})
    copy.slot.inspect_objects("orders.o5", nil, 100, 100, copy.now).failed.should eq 1
    copy.slot.inspect_objects("others", nil, 100, 100, copy.now).checked.should eq 0
    copy.state.should eq before
  end

  it "leave changes to methods" do
    all = Objects::Classes.new
    all.only_methods(Objects::Pattern.new("probe.*"))
    all.add(Objects::ObjectClass.new(Objects::Pattern.new("probe.*"), PROBE))
    copy = SlotCopy.new(all).lead
    copy.refused("set", "probe.a.x", 1_i64).should eq "REFUSED"
    copy.call("probe.a.incr").should eq 1
    copy.try("incr", "probe.a.number").as(Tremula::ClientError).message.should eq "REFUSED methods-only: only methods can change this (gate methods-only of probe.a)"
    copy.refused("del", "probe").should eq "REFUSED"
    copy.refused("batch", nil, value_of([["incr", "probe.a.number"]])).should eq "REFUSED"
    copy.read("get", "probe.a.number").should eq 1
    copy.write("touch", "probe.a.number")
    # Calls that come back after a split are still calls.
    second = SlotCopy.new(all).lead(2, from: copy, count: copy.last_seq - 1)
    second.slot.salvage(copy.slot.log.after(second.last_seq).not_nil!, second.now, copy.last_seq).conflicts.should eq 0
    second.get("probe.a.number").should eq 1
  end

  it "tell methods who has called them" do
    all = Objects::Classes.new
    all.add(Objects::ObjectClass.new(Objects::Pattern.new("probe.*"), PROBE))
    copy = SlotCopy.new(all).lead
    {"ann", 7_i64, 1.5, false, Bytes[1, 2], Time.utc(2030, 1, 1), value_of({"id" => 7, "roles" => ["a", "b"]}), value_of([1, nil])}.each do |user|
      copy.try("call", "probe.a.who", as: user, by: "shop").should eq user
      copy.try("call", "probe.a.token", as: user, by: "shop").should eq "shop"
    end
    copy.try("call", "probe.a.who", by: "shop").should be_nil
    copy.try("call", "probe.a.token", by: "shop").should eq "shop"
    copy.try("call", "probe.a.token", as: "ann").should be_nil
    copy.send(Request.new("call", "probe.a.who")).as(Tremula::ClientError).code.should eq "TRYAGAIN"
  end

  describe "in the configuration" do
    it "are read from texts" do
      order = File.expand_path("../examples/objects/order/order.wasm", __DIR__)
      config = Tremula::Config.new
      config.store = "mem:"
      config.methods_only << "locked.*"
      config.object_classes << "orders.*=#{order},mode=report,name=rules" << "users.*=#{order}"
      config.object_classes << "probe.*=#{__DIR__}/objects/probe.wasm" << "orders.*=#{__DIR__}/objects/gatekeeper.wasm,settings=#{__DIR__}/objects/mode.txt"
      gates = config.cluster_settings.classes.gates
      gates.map { |gate| {gate.pattern.text, gate.name, gate.report?} }.should eq [
        {"locked.*", "methods-only", false}, {"orders.*", "rules", true}, {"users.*", "order", false}, {"orders.*", "gatekeeper", false},
      ]
    end

    it "hand settings to the component as they are" do
      problem = ->(settings : Bytes?) { expect_raises(Objects::Failure) { Objects::ObjectClass.new(Objects::Pattern.new("a.*"), GATEKEEPER, LIMITS, "gate", settings) }.message }
      problem.call("{not: [a format".to_slice).should eq %(its settings are wrong: there is no mode "{not: [a format")
      problem.call(Bytes[0, 1, 13, 10]).should eq %(its settings are wrong: there is no mode "\\0\\u{1}")
      problem.call(nil).should eq %(its settings are wrong: there is no mode "")
    end

    it "have to make sense" do
      classes = Objects::Classes.new
      probe, gate = "#{__DIR__}/objects/probe.wasm", "#{__DIR__}/objects/gatekeeper.wasm"
      settings = "settings=#{__DIR__}/objects/mode.txt"
      {
        "a.*"                                => "expected PATTERN=FILE",
        "a.*=missing.wasm"                   => "Can't read missing.wasm",
        "a.*=#{gate},#{settings},mode=maybe" => "must be enforce or report",
        "a.*=#{gate},color=red"              => "unknown option",
        "a.*=#{gate}"                        => "its settings are wrong",
        "a.*=#{probe},mode=report"           => "is no gate",
        "a.*=#{probe},#{settings}"           => "it takes no settings",
        "a b=#{probe}"                       => "is not a pattern",
      }.each { |spec, message| expect_raises(ArgumentError, message) { classes.add(spec, LIMITS) } }
      classes.add("a.*=#{gate},#{settings}", LIMITS)
      expect_raises(ArgumentError, "two plugins called gatekeeper") { classes.add("a.*=#{gate},#{settings}", LIMITS) }
      classes.add("a.*=#{gate},#{settings},name=again", LIMITS)
      config = Tremula::Config.new
      config.methods_only << "a.*"
      expect_raises(ArgumentError, "methods-only needs a store") { config.cluster_settings }
    end
  end
end

describe "What gates cost" do
  it "is little garbage for a write to one object" do
    copy = SlotCopy.new(keeper("accept")).lead
    copy.write("set", "orders.a", value_of({"note" => "x", "total" => 1}))
    request = Request.new("set", "orders.a.note", "abc")
    100.times { copy.send(request.by(copy.caller)) }
    before = GC.stats.total_bytes
    1000.times { copy.send(request.by(copy.caller)) }
    # All threads wait while garbage is collected, so this matters more than it seems to.
    ((GC.stats.total_bytes - before) // 1000).should be < 2000
  end

  it "doesn't include making instances, which are ready before" do
    object_class = Objects::ObjectClass.new(Objects::Pattern.new("orders.*"), GATEKEEPER, LIMITS, "accept", "accept".to_slice, ready: 3)
    object_class.idle.should eq 3
    copy = SlotCopy.new(Objects::Classes.new.tap(&.add(object_class))).lead
    10.times { |i| copy.write("set", "orders.a", i.to_i64) }
    object_class.idle.should eq 3
  end
end

describe Tremula::Storage::NodeCodec do
  it "encodes what is there as if it were copied before" do
    copy = SlotCopy.new(Objects::Classes.new).lead
    fill(copy, "all")
    copy.write("set", "all.soon", "over", {ttl_ms: 10_i64})
    copy.write("set", "all.deep", value_of({"list" => [[1, "é"], {"b" => 1.5}], "none" => {} of String => Int32}))
    {copy.now, copy.now + 1.second, copy.now + 100.days}.each do |now|
      path = Tremula::Shard::Path.new << Pathological::KeySegment.new("all")
      copy.slot.shard.inspect_within(path, now) do |node|
        node = node.not_nil!
        io = IO::Memory.new
        Tremula::Storage::NodeCodec.encode_value_of(node, now, io)
        io.to_slice.should eq Tremula::Wire::Codec.encode_value(node.to_value(now))
      end
    end
  end
end
