require "spec"
require "../src/tremula-server"
require "./objects/slot_copy"

private alias Request = Tremula::Wire::Request
private alias WriteId = Tremula::Cluster::WriteId
private alias Objects = Tremula::Objects
private alias Fields = Hash(String, Tremula::Value)

private FLASH_SALE = Objects::ObjectClass.new(Objects::Pattern.new("sales.*"), {{ read_file("#{__DIR__}/../examples/objects/flash-sale/flash_sale.wasm") }}.to_slice)
private PROBE      = Objects::ObjectClass.new(Objects::Pattern.new("probe.*"), {{ read_file("#{__DIR__}/objects/probe.wasm") }}.to_slice)
private CLASSES    = Objects::Classes.new.tap { |classes| [FLASH_SALE, PROBE].each { |object_class| classes.add(object_class) } }

private def map(**pairs) : Fields
  SlotCopy.map(**pairs)
end

private class Copy < SlotCopy
  def initialize(classes : Objects::Classes = CLASSES, eviction = Tremula::EvictionPolicy::NoEviction)
    super(classes, eviction)
  end

  def balance(item : String) : Int64
    fields = get(item).as(Fields)
    held = fields["holds"]?.try(&.as(Fields).each_value.sum(0_i64, &.as(Fields)["quantity"].as(Int64))) || 0_i64
    confirmed = fields["confirmed"]?.try(&.as(Fields).each_value.sum(0_i64, &.as(Int64))) || 0_i64
    confirmed.should eq fields["sold"]
    fields["stock"].as(Int64) + held + confirmed
  end
end

# Refuses one change, and accepts all others.
private class Once < Objects::Gate
  @done = false

  def checks? : Bool
    true
  end

  def authorizes? : Bool
    false
  end

  def check(invocation : Objects::Invocation, change : Objects::ChangeOf) : Objects::Refusal?
    return if @done
    @done = true
    Objects::Refusal.new("once", "not this one")
  end

  def authorize(invocation : Objects::Invocation, access : Objects::AccessTo) : Objects::Refusal?
  end
end

describe "Objects" do
  it "do what a flash sale needs" do
    copy = Copy.new.lead
    copy.call("sales.shoes.open", stock: 10_i64).should be_true
    hold = copy.call("sales.shoes.reserve", quantity: 3_i64).as(Fields)
    hold["expires_at"].should eq copy.now + 1.minute
    copy.get("sales.shoes.stock").should eq 7
    copy.call("sales.shoes.reserve", quantity: 2_i64, hold: "mine")
    copy.balance("sales.shoes").should eq 10
    copy.call("sales.shoes.confirm", hold: hold["hold"].as(String)).should eq 3
    copy.call("sales.shoes.cancel", hold: "mine").should eq 7
    copy.balance("sales.shoes").should eq 10
    copy.refusal("sales.shoes.reserve", quantity: 8_i64).should eq "REFUSED sold-out: only 7 left"
    copy.refusal("sales.shoes.confirm", hold: "mine").should start_with "REFUSED no-hold"
    copy.check_copies
  end

  it "record a call as one entry, which has all that replicas need" do
    copy = Copy.new.lead
    copy.call("sales.shoes.open", stock: 10_i64)
    before, version = copy.last_seq, copy.slot.shard.version
    copy.call("sales.shoes.reserve", hold: "a")
    copy.last_seq.should eq before + 1
    copy.slot.shard.version.should eq version + 1
    request = Tremula::Wire::Codec.decode_request(copy.slot.log.after(before).not_nil!.last.payload)
    request.op.should eq "object.apply"
    copy.check_copies
  end

  it "undo everything if a method fails in any way" do
    copy = Copy.new.lead
    copy.write("set", "probe.a", map(a: "text", number: 1_i64, gone: map(x: 1_i64, y: "text"), map: map(z: 1_i64)))
    copy.write("expire", "probe.a.a", opts: {ttl_ms: 5_000_i64})
    copy.write("expire", "probe.a.lasting", opts: {ttl_ms: 5_000_i64})
    copy.write("set", "probe.a.lasting", 1_i64, {ttl_ms: 5_000_i64})
    copy.write("expire", "probe.a", opts: {idle_ttl_ms: 60_000_i64})
    copy.engine.index_create("numbers", "probe", "number", copy.now)
    # The first call is what notes that there is a class.
    copy.call("probe.a.noop")
    copy.after(10.milliseconds)
    before, used, seq = copy.state, copy.slot.shard.used_bytes, copy.last_seq
    events = Array(Tremula::Value).new
    copy.broker.subscribe_watch("probe", 1_u64) { |event| events << event }

    {
      "change_and_refuse" => "REFUSED no: on purpose",
      "change_and_trap"   => "FAILED",
      "change_and_spin"   => "FAILED",
      "change_and_linger" => "limit exceeded",
      "change_and_sleep"  => "can't wait",
      "flood"             => "changes more than",
      "hoard"             => "FAILED",
    }.each do |method, message|
      copy.refusal("probe.a.#{method}").should contain message
      copy.state.should eq before
      copy.slot.shard.used_bytes.should eq used
      copy.last_seq.should eq seq
      copy.slot.shard.dirty?.should be_false
      copy.engine.index_query("numbers", 1_i64, now: copy.now).should eq ["probe.a"]
    end
    events.should be_empty

    copy.call("probe.a.change").should be_true
    copy.engine.index_query("numbers", 6_i64, now: copy.now).should eq ["probe.a"]
    copy.get("probe.a").should eq map(a: "changed", number: 6_i64, map: 1_i64, new: map(deep: true), lasting: 1_i64)
    eventually_true { events.size == 8 }
    copy.check_copies
  end

  it "leave no trace of what was undone at random" do
    rng = Random.new(42)
    copy = Copy.new.lead
    paths = {"a", "b", "a.x", "a.y", "b.z.w", "c", "c.d.e.f", ""}
    shard = copy.slot.shard
    base = [Pathological::KeySegment.new("probe").as(Pathological::PathSegment), Pathological::KeySegment.new("r").as(Pathological::PathSegment)]
    2_000.times do |_|
      copy.after(rng.rand(20).milliseconds)
      copy.write("set", "probe.r", map(a: 1_i64, s: "text")) if copy.get("probe.r").nil?
      copy.try("set", "probe.r.b", map(q: "text" * rng.rand(50)), {idle_ttl_ms: 50_i64}) if rng.rand(20) == 0
      whole = shard.dump
      before, used = copy.state, shard.used_bytes
      changes = Array(Objects::Change).new
      keep = rng.next_bool
      shard.record(copy.now) do |now|
        shard.transaction do
          rng.rand(1..8).times do
            path = paths.sample(rng)
            change = case rng.rand(6)
                     when 0, 1 then Objects::Change.new(:put, path, "new" * rng.rand(100), rng.next_bool ? now + rng.rand(1..80).milliseconds : nil)
                     when 2    then Objects::Change.new(:put, path, map(x: 1_i64, y: map(z: "text")))
                     when 3    then Objects::Change.new(:assign, path, rng.rand(100).to_i64)
                     when 4    then Objects::Change.new(:remove, path)
                     else           Objects::Change.new(:expire, path, nil, rng.next_bool ? now + rng.rand(1..80).milliseconds : nil)
                     end
            change.apply(shard, base, now)
            changes << change
          rescue Tremula::ClientError
            # Such as something below a number, which must not have changed anything, either.
          end
          keep
        end
      end
      unless keep
        copy.state.should eq before
        shard.used_bytes.should eq used
        shard.dirty?.should be_false
      end
      shard.used_bytes.should eq shard_bytes(copy)
      next unless keep && shard.dirty?
      # The same changes have the same effect on another copy.
      other = Copy.new
      other.slot.shard.load(whole) { Array(String).new }
      raw = [nil, changes.map(&.to_value.as(Tremula::Value)), nil] of Tremula::Value
      request = Tremula::Wire::Codec.decode_request(Tremula::Wire::Codec.encode_request(Request.new(Objects::APPLY, "probe.r", raw)))
      other.slot.shard.record(shard.clock) { |now| Objects.apply(other.engine, other.slot.shard, request, now) }
      other.state.should eq copy.state
    end
  end

  it "answer a repeated call without running it again" do
    copy = Copy.new.lead
    copy.call("sales.shoes.open", stock: 10_i64)
    id = WriteId.new("client", 1_i64, 1_i64)
    first = copy.write("call", "sales.shoes.reserve", map(quantity: 2_i64), id: id)
    copy.write("call", "sales.shoes.reserve", map(quantity: 2_i64), id: id).should eq first
    copy.get("sales.shoes.stock").should eq 8

    # The next primary knows it, too, without having run it.
    successor = Copy.new.lead(2_i64, copy)
    successor.write("call", "sales.shoes.reserve", map(quantity: 2_i64), id: id).should eq first
    successor.get("sales.shoes.stock").should eq 8

    # A refusal isn't final.
    id = WriteId.new("client", 2_i64, 2_i64)
    copy.try("call", "sales.shoes.confirm", map(hold: "x"), id: id).should be_a Tremula::ClientError
    copy.call("sales.shoes.reserve", hold: "x")
    copy.write("call", "sales.shoes.confirm", map(hold: "x"), id: id).should eq 1
  end

  it "pass on all kinds of values" do
    copy = Copy.new.lead
    values = map(
      null: nil, yes: true, int: -5_i64, float: 1.5, text: "ä", bytes: Bytes[1, 2], time: Time.unix_ms(1_234_567),
      map: map(a: map(b: 1_i64)), list: [1_i64, "x"] of Tremula::Value, set: Set(Tremula::Value){1_i64, 2_i64},
    )
    copy.call("probe.a.echo", **{x: nil}).should eq map(x: nil)
    copy.write("call", "probe.a.echo", values).should eq values
    values.each do |name, value|
      next if value.nil?
      copy.write("call", "probe.a.put", Fields{"path" => name, "value" => value}).should be_true
      copy.get("probe.a.#{name}").should eq value
      copy.call("probe.a.get", path: name).should eq value
    end
    copy.call("probe.a.children", path: "map").should eq map(a: nil)
    copy.call("probe.a.get", path: "nothing").should be_nil
    copy.call("probe.a.ttl", path: "nothing").should eq -2
    copy.call("probe.a.ttl", path: "int").should eq -1
    copy.call("probe.a.put", path: "int", value: 1_i64, ttl_ms: 500_i64)
    copy.call("probe.a.ttl", path: "int").should eq 500
    nan = Set(Tremula::Value){Float64::NAN}
    copy.refusal("probe.a.put", path: "set", value: nan).should contain "NaN can't be a member"
    copy.refusal("probe.a.put", path: "map.set", value: map(a: nan)).should contain "NaN can't be a member"
    copy.check_copies
  end

  it "can't get out of their object" do
    copy = Copy.new.lead
    copy.write("set", "probe.b.secret", 1_i64)
    copy.write("set", "probe.a.list", [1_i64] of Tremula::Value)
    ["..b.secret", ".", "$", "*", "a..b", "list[0]", "^.b", "a b", "$.probe.b", "**", "a." * 200 + "a"].each do |path|
      copy.refusal("probe.a.get", path: path).should start_with "REFUSED invalidpath"
      copy.refusal("probe.a.put", path: path, value: 1_i64).should start_with "REFUSED invalidpath"
    end
    copy.get("probe").should eq map(b: map(secret: 1_i64), a: map(list: [1_i64] of Tremula::Value))
  end

  it "need a class, and an object below the ownership root" do
    copy = Copy.new.lead
    copy.refusal("other.a.reserve").should start_with "NOCLASS"
    copy.refusal("probe.noop").should start_with "NOCLASS"
    copy.engine.set_depth("probe", 3, copy.now)
    copy.refusal("probe.a.noop").should start_with "INVALIDPATH"
  end

  it "refuse classes that overlap or aren't any" do
    classes = Objects::Classes.new
    classes.add(PROBE)
    {"probe.*", "probe", "*.a", "probe.*.x", "*"}.each do |pattern|
      other = Objects::ObjectClass.new(Objects::Pattern.new(pattern), {{ read_file("#{__DIR__}/objects/probe.wasm") }}.to_slice)
      expect_raises(ArgumentError, "two classes") { classes.add(other) }
    end
    {"", "a..b", "a.**", "a[0]"}.each { |pattern| expect_raises(ArgumentError) { Objects::Pattern.new(pattern) } }
    expect_raises(ArgumentError, "Can't use") { classes.add("x.*=#{__FILE__}", Objects::Limits.new) }
    expect_raises(ArgumentError, "Can't read") { classes.add("x.*=nowhere", Objects::Limits.new) }
  end

  it "keep what they have in memory only as long as instances are reused" do
    # That is why classes must not rely on it.
    isolated = Objects::Classes.new
    isolated.add(Objects::ObjectClass.new(Objects::Pattern.new("probe.*"), {{ read_file("#{__DIR__}/objects/probe.wasm") }}.to_slice, Objects::Limits.new(isolated: true)))
    copy = Copy.new(isolated).lead
    3.times { copy.call("probe.a.remember").should eq 0 }
  end

  describe "when something expires" do
    it "returns what was reserved together with removing the hold" do
      copy = Copy.new.lead
      copy.call("sales.shoes.open", stock: 5_i64)
      copy.call("sales.shoes.reserve", quantity: 2_i64, hold: "a", ttl_ms: 1_000_i64)
      copy.call("sales.shoes.reserve", quantity: 1_i64, hold: "b", ttl_ms: 5_000_i64)
      copy.after(2.seconds)
      before = copy.last_seq
      copy.sweep.should be_true
      copy.last_seq.should eq before + 1
      copy.get("sales.shoes.stock").should eq 4
      copy.balance("sales.shoes").should eq 5
      copy.sweep.should be_false
      copy.check_copies
    end

    it "happens before anything else sees the object" do
      copy = Copy.new.lead
      copy.call("sales.shoes.open", stock: 1_i64)
      copy.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      copy.refusal("sales.shoes.reserve", hold: "b").should contain "sold-out"
      copy.after(1.second)
      # There was no sweep yet.
      copy.call("sales.shoes.reserve", hold: "b", ttl_ms: 1_000_i64)
      copy.refusal("sales.shoes.confirm", hold: "a").should contain "no-hold"
      copy.balance("sales.shoes").should eq 1
      copy.after(1.second)
      # Nor can an ordinary write take the place of a hold that wasn't returned.
      copy.write("set", "sales.shoes.holds.b", map(quantity: 0_i64))
      copy.get("sales.shoes.stock").should eq 1
      copy.check_copies
    end

    it "gives the same class the last word if the primary changes in between" do
      copy = Copy.new.lead
      copy.call("sales.shoes.open", stock: 1_i64)
      copy.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      copy.write("set", "other", 1_i64, {ttl_ms: 1_000_i64})
      copy.after(2.seconds)
      successor = Copy.new.lead(2_i64, copy)
      # A sweep that is replayed doesn't take the hold.
      copy.slot.shard.sweep(copy.now)
      copy.engine.shards[0].expiry_heap_size.should eq 1
      successor.sweep
      successor.get("sales.shoes.stock").should eq 1
      successor.balance("sales.shoes").should eq 1
      successor.check_copies
    end

    it "waits if this node doesn't have the class" do
      copy = Copy.new.lead
      copy.call("sales.shoes.open", stock: 3_i64)
      copy.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      without = Copy.new(Objects::Classes::NONE).lead(2_i64, copy).after(2.seconds)
      without.write("set", "plain", 1_i64, {ttl_ms: 1_i64})
      without.after(1.second).sweep.should be_true
      without.slot.shard.nearest_version(without.engine.parse_path("sales.shoes.holds.a"))[1].should be_true
      without.slot.overdue_objects.should eq 1
      without.refusal("sales.shoes.reserve").should start_with "OVERDUE"
      without.refusal("sales.boots.open", stock: 1_i64).should start_with "NOGATE"
      without.try("set", "sales.shoes.stock", 1_i64).as(Tremula::ClientError).code.should eq "OVERDUE"
      without.try("merge", "sales", map(shoes: map(stock: 1_i64))).as(Tremula::ClientError).code.should eq "OVERDUE"
      # Everything else goes on.
      without.write("incr", "plain").should eq 1
      without.write("incr", "sales.other").should eq 1

      successor = Copy.new.lead(3_i64, without)
      successor.sweep
      successor.balance("sales.shoes").should eq 3
      successor.get("sales.shoes.stock").should eq 3

      # Removing all of it is always possible.
      without.write("del", "sales.shoes").should eq 1
      without.call("probe.a.noop") rescue nil
      without.sweep
      without.slot.overdue_objects.should eq 0
      without.check_copies
    end

    it "happens as for plain data once the class is detached, also if it had failed before" do
      copy = Copy.new.lead
      copy.call("sales.shoes.open", stock: 9_i64)
      copy.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      copy.call("sales.shoes.reserve", hold: "b", ttl_ms: 3_000_i64)
      copy.call("sales.shoes.reserve", hold: "c", ttl_ms: 60_000_i64)
      stuck = Copy.new(Objects::Classes::NONE).lead(2_i64, copy).after(2.seconds)
      stuck.sweep
      stuck.slot.overdue_objects.should eq 1

      stuck.attach(Objects::Classes::NONE).sweep.should be_true
      stuck.slot.overdue_objects.should eq 0
      stuck.get("sales.shoes.holds").as(Fields).keys.sort!.should eq ["b", "c"]
      # Nobody returns what was reserved.
      stuck.get("sales.shoes.stock").should eq 6
      stuck.after(2.seconds).write("incr", "sales.shoes.stock", 1_i64).should eq 7
      stuck.sweep
      stuck.get("sales.shoes.holds").as(Fields).keys.should eq ["c"]
      stuck.check_copies

      # It can be attached again.
      again = Copy.new.lead(3_i64, stuck).attach(CLASSES)
      again.after(2.minutes).sweep
      again.get("sales.shoes.stock").should eq 8
      again.check_copies
    end

    it "is tried again if the class fails" do
      {"stuck", "broken"}.each do |obstacle|
        copy = Copy.new.lead
        copy.call("probe.a.put", path: obstacle, value: true)
        copy.call("probe.a.put", path: "x.y", value: "last words", ttl_ms: 10_i64)
        copy.write("set", "probe.b.x", 1_i64, {ttl_ms: 10_i64})
        copy.after(1.second)
        before = copy.last_seq
        copy.sweep
        # Nothing of that has remained, and other objects aren't affected.
        copy.last_seq.should eq before + 1
        copy.get("probe.a.tries").should be_nil
        copy.get("probe.b.log.x").should eq 1
        copy.refusal("probe.a.noop").should start_with "OVERDUE"
        copy.slot.overdue_objects.should eq 1
        sleep 150.milliseconds
        copy.sweep
        copy.try("del", "probe.a.#{obstacle}").as(Tremula::ClientError).code.should eq "OVERDUE"
        copy.check_copies
        copy.write("del", "probe.a")
        copy.sweep
        copy.slot.overdue_objects.should eq 0
      end
    end

    it "only needs the class for parts of an object" do
      copy = Copy.new.lead
      copy.call("sales.shoes.open", stock: 3_i64)
      copy.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      copy.write("expire", "sales.shoes", opts: {ttl_ms: 500_i64})
      copy.after(2.seconds).sweep
      copy.get("sales").should eq Fields.new
      copy.slot.overdue_objects.should eq 0
      copy.check_copies
    end

    it "can be put off, and isn't due any more after a confirmation" do
      copy = Copy.new.lead
      copy.call("sales.shoes.open", stock: 3_i64)
      copy.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      copy.call("sales.shoes.reserve", hold: "b", ttl_ms: 1_000_i64)
      copy.write("expire", "sales.shoes.holds.a", opts: {ttl_ms: 5_000_i64})
      copy.call("sales.shoes.confirm", hold: "b")
      copy.after(2.seconds).sweep
      copy.get("sales.shoes.stock").should eq 1
      copy.after(4.seconds).sweep
      copy.get("sales.shoes.stock").should eq 2
      copy.balance("sales.shoes").should eq 3
      copy.check_copies
    end

    it "handles as many at a time as the sweep does" do
      copy = Copy.new.lead
      copy.call("sales.shoes.open", stock: 100_i64)
      100.times { |i| copy.call("sales.shoes.reserve", hold: "h#{i}", ttl_ms: 1_000_i64) }
      copy.after(2.seconds).sweep(30)
      copy.get("sales.shoes.stock").should eq 30
      3.times { copy.sweep(30) }
      copy.get("sales.shoes.stock").should eq 100
      copy.check_copies
    end
  end

  describe "under eviction" do
    it "go as a whole" do
      copy = Copy.new(eviction: Tremula::EvictionPolicy::AllKeysLRU).lead
      copy.call("sales.shoes.open", stock: 3_i64)
      copy.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      copy.slot.shard.victims(10, copy.now).map { |path| Tremula::Paths.join(path) }.should eq ["sales"]
    end

    it "don't lose parts that have an expiry" do
      copy = Copy.new(eviction: Tremula::EvictionPolicy::VolatileTTL).lead
      copy.call("sales.shoes.open", stock: 3_i64)
      copy.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      copy.write("set", "plain", 1_i64, {ttl_ms: 10_000_i64})
      copy.slot.shard.victims(10, copy.now).map { |path| Tremula::Paths.join(path) }.should eq ["plain"]
      copy.slot.shard.victim(copy.after(5.seconds).now).not_nil![0].size.should eq 1
    end
  end

  describe "that a slot went on without" do
    it "are made up for if nobody has used the object since" do
      old = Copy.new.lead
      old.call("sales.shoes.open", stock: 3_i64)
      old.call("sales.hats.open", stock: 3_i64)
      common = old.last_seq
      old.call("sales.shoes.reserve", hold: "a")
      old.call("sales.shoes.confirm", hold: "a")
      old.call("sales.hats.reserve", hold: "b")

      current = Copy.new.lead(2_i64, old, common)
      current.call("sales.hats.reserve", hold: "c")
      result = current.slot.salvage(old.slot.log.after(common).not_nil!, current.now, old.last_seq)
      # It is the same slot, but only the object matters.
      {result.applied, result.conflicts}.should eq({3, 1})
      current.get("sales.shoes.confirmed").should eq map(a: 1_i64)
      current.get("sales.hats.holds").as(Fields).keys.should eq ["c"]
      current.balance("sales.shoes").should eq 3
      current.balance("sales.hats").should eq 3
      current.check_copies
    end

    it "are left out along with all that came later if one of them may have been repeated" do
      old = Copy.new.lead
      old.call("sales.shoes.open", stock: 3_i64)
      common = old.last_seq
      old.write("call", "sales.shoes.reserve", map(hold: "a"), id: WriteId.new("client", 1_i64, 1_i64))
      old.call("sales.shoes.reserve", hold: "b")
      current = Copy.new.lead(2_i64, old, common).after(2.hours)
      result = current.slot.salvage(old.slot.log.after(common).not_nil!, current.now, 0_i64)
      {result.applied, result.conflicts, result.abandoned}.should eq({2, 1, 1})
      current.balance("sales.shoes").should eq 3
    end

    it "count what has expired only once if later calls have seen that" do
      old = Copy.new.lead
      old.call("sales.shoes.open", stock: 3_i64)
      old.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      common = old.last_seq
      old.after(2.seconds).sweep
      old.call("sales.shoes.reserve", hold: "b")
      current = Copy.new.lead(2_i64, old, common)
      result = current.slot.salvage(old.slot.log.after(common).not_nil!, current.now, old.last_seq)
      {result.applied, result.conflicts}.should eq({2, 0})
      current.sweep
      current.get("sales.shoes.holds").as(Fields).keys.should eq ["b"]
      current.get("sales.shoes.stock").should eq 2
      current.balance("sales.shoes").should eq 3
      current.check_copies

      # Here, someone else was faster.
      current = Copy.new.lead(2_i64, old, common)
      current.call("sales.shoes.reserve", hold: "c")
      current.slot.salvage(old.slot.log.after(common).not_nil!, current.now, old.last_seq).conflicts.should eq 1
      current.sweep
      current.get("sales.shoes.holds").as(Fields).keys.should eq ["c"]
      current.balance("sales.shoes").should eq 3
      current.check_copies
    end

    it "never count anything twice, whatever happened on both sides" do
      rng = Random.new(ENV["SALVAGE_SEED"]?.try(&.to_u64) || 1_u64)
      items = %w[sales.a sales.b sales.c]
      (ENV["SALVAGE_ROUNDS"]?.try(&.to_i) || 150).times do |round|
        holds = 0
        use = ->(copy : Copy, name : String, times : Int32) do
          times.times do
            item, hold = items.sample(rng), "#{name}#{rng.rand(holds + 1)}"
            hold = "o#{rng.rand(holds + 1)}" if rng.rand(3) == 0
            case rng.rand(8)
            when 0..2
              holds += 1
              copy.try("call", "#{item}.reserve", map(hold: "#{name}#{holds}", quantity: rng.rand(1..2).to_i64, ttl_ms: rng.rand(500..4_000).to_i64))
            when 3 then copy.try("call", "#{item}.cancel", map(hold: hold))
            when 4 then copy.try("call", "#{item}.confirm", map(hold: hold))
            when 5 then copy.write("set", "#{item}.note", rng.rand(9).to_i64)
            when 6 then copy.after(rng.rand(1_500).milliseconds)
            else        copy.sweep
            end
          end
        end
        old = Copy.new.lead
        items.each { |item| old.call("#{item}.open", stock: 9_i64) }
        use.call(old, "o", rng.rand(12))
        common = old.last_seq
        current = Copy.new.lead(2_i64, old, common)
        use.call(old, "o", rng.rand(1..12))
        use.call(current, "c", rng.rand(8))
        current.now = {old.now, current.now}.max if rng.rand(2) == 0
        next if old.last_seq == common
        waiting = [{old, old.slot.log.after(common).not_nil!}]
        term = 2_i64
        until waiting.empty?
          from, lost = waiting.sample(rng)
          part = lost.shift(rng.rand(1..lost.size))
          waiting.reject!(&.[1].empty?)
          current.slot.salvage(part, current.now, from.last_seq)
          use.call(current, "c", rng.rand(3))
          if term < 5 && rng.rand(4) == 0
            # The next one lacks some of it, and gets everything once more.
            term += 1
            former, kept = current, rng.rand(common..current.last_seq)
            current = Copy.new.lead(term, former, kept)
            waiting = [{old, old.slot.log.after(common).not_nil!}]
            left = former.slot.log.after(kept).not_nil!
            waiting << {former, left} unless left.empty?
            use.call(current, "c", rng.rand(3))
          end
          next if rng.rand(2) == 0
          # What has expired is returned with that.
          current.sweep
          items.each { |item| current.balance(item).should eq(9), "#{item} in round #{round}" }
        end
        current.now = {old.now, current.now}.max
        current.after(5.seconds).sweep
        items.each do |item|
          current.balance(item).should eq(9), "#{item} at the end of round #{round}"
          current.get("#{item}.holds").as?(Fields).try(&.empty?).should_not be_false
        end
        current.check_copies
      end
    end

    it "are left out if they have seen something that a gate doesn't accept any more" do
      old = Copy.new.lead
      old.call("sales.shoes.open", stock: 3_i64)
      common = old.last_seq
      old.call("sales.shoes.reserve", hold: "a")
      old.call("sales.shoes.reserve", hold: "b")
      all = Objects::Classes.new.tap { |classes| classes.add(FLASH_SALE) }
      all.gates << Once.new(Objects::Pattern.new("sales.*"), "once")
      current = Copy.new(all).lead(2_i64, old, common)
      current.attach(all)
      lost = old.slot.log.after(common).not_nil!
      current.slot.salvage(lost, current.now, old.last_seq).conflicts.should eq 2
      current.get("sales.shoes.stock").should eq 3
      current.balance("sales.shoes").should eq 3
      current.slot.salvage(lost, current.now, old.last_seq).applied.should eq 0
    end

    it "leave expiries to the current primary" do
      old = Copy.new.lead
      old.call("sales.shoes.open", stock: 3_i64)
      old.call("sales.shoes.reserve", hold: "a", ttl_ms: 1_000_i64)
      common = old.last_seq
      old.after(2.seconds).sweep
      current = Copy.new.lead(2_i64, old, common)
      result = current.slot.salvage(old.slot.log.after(common).not_nil!, current.now, old.last_seq)
      result.conflicts.should eq 0
      current.sweep
      current.get("sales.shoes.stock").should eq 3
      current.balance("sales.shoes").should eq 3
    end
  end
end

private def eventually_true(& : -> Bool) : Nil
  1_000.times do
    return if yield
    sleep 2.milliseconds
  end
  fail("This did not happen")
end

# What everything takes, counted anew.
private def shard_bytes(copy : Copy) : Int64
  other = Copy.new
  other.slot.shard.load(copy.slot.shard.dump) { Array(String).new }
  other.slot.shard.used_bytes
end
