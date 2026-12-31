require "spec"
require "../src/tremula-server"
require "./objects/slot_copy"

private alias Objects = Tremula::Objects

private ORDER = {{ read_file("#{__DIR__}/../examples/objects/order/order.wasm") }}.to_slice
private PAID  = "paid: this can't change once the order is paid"
private STEP  = "step: an order goes from new to paid to sent"

private def rules(report = false) : Objects::Classes
  limits = Objects::Limits.new(time: 200.milliseconds)
  Objects::Classes.new.tap(&.add(Objects::ObjectClass.new(Objects::Pattern.new("orders.*"), ORDER, limits, "order"), report))
end

private def value_of(pairs) : Tremula::Value
  Tremula::ValueHelpers.coerce(pairs)
end

private def line(count, price = 10)
  {"sku" => "s", "count" => count, "price" => price}
end

private def good
  {"customer" => "ann", "state" => "new", "total" => 50, "lines" => {"a" => line(2), "b" => line(3)}}
end

# What the gate says about a write, or nil. That shouldn't leave anything.
private def problem(copy : SlotCopy, op : String, path : String?, value : Tremula::Value = nil, opts = nil) : String?
  before = copy.state
  error = copy.try(op, path, value, opts).as?(Tremula::ClientError) || return nil
  copy.state.should eq before
  fail "#{op} #{path}: #{error.message}" unless error.code == "REFUSED"
  error.message.not_nil!.lchop("REFUSED ").partition(" (gate")[0]
end

private def with_order : SlotCopy
  SlotCopy.new(rules).lead.tap(&.write("set", "orders.1", value_of(good)))
end

# Something that could happen to an order, with about half of it being wrong.
private def random_change(random : Random, order : String) : {String, Tremula::Value, NamedTuple(ttl_ms: Int64)?}
  name = {"a", "b", "c", "d"}.sample(random)
  case random.rand(20)
  when 0 then return {"set", value_of(good), nil}
  when 1 then return {"del", nil, nil}
  when 2 then return {"set", value_of(good.merge({"total" => 40})), nil}
  when 3 then return {"expire", nil, {ttl_ms: random.rand(1..400).to_i64}}
  when 4 then return {"merge", value_of({"lines" => {name => line(1)}, "total" => 50}), nil}
  end
  count = random.rand(1..3)
  # Often what fits to a new line. The rest is up to chance.
  operations = case random.rand(4)
               when 0 then [value_of(["incr", "#{order}.lines.#{name}.count", count]), value_of(["incr", "#{order}.total", count * 10])]
               when 1 then [value_of(["set", "#{order}.lines.#{name}#{random.rand(100)}", line(count)]), value_of(["incr", "#{order}.total", count * 10])]
               else        [] of Tremula::Value
               end
  random.rand((operations.empty? ? 1 : 0)..2).times do
    operations << value_of(
      case random.rand(18)
      when  0 then ["del", "#{order}.lines.#{name}"]
      when  1 then ["decr", "#{order}.total", {10, 20, 30}.sample(random)]
      when  2 then ["set", "#{order}.state", {"new", "new", "paid", "sent", "lost"}.sample(random)]
      when  3 then ["set", "#{order}.note", "x" * {5, 200, 201}.sample(random)]
      when  4 then ["set", "#{order}.lines.#{name}", line({0, 1, 4_000_000_000}.sample(random), {0, 10, 9_000_000_000_000_000_000}.sample(random))]
      when  5 then ["set", "#{order}.lines.#{name}.price", {10, 20, -1}.sample(random)]
      when  6 then ["set", "#{order}.lines.#{name}.sku", "new"]
      when  7 then ["set", "#{order}.lines.#{name}.more", 1]
      when  8 then ["del", "#{order}.lines"]
      when  9 then ["set", "#{order}.customer", {"ann", "bob"}.sample(random)]
      when 10 then ["expire", "#{order}.lines.#{name}", nil, {"ttl_ms" => random.rand(1..50)}]
      when 11 then ["hll.add", "#{order}.#{{"total", "note", "lines.#{name}.count"}.sample(random)}", ["a"]]
      when 12 then ["set", "#{order}.total", {50, 60, "50"}.sample(random)]
      when 13 then ["del", "#{order}.#{{"note", "total", "state", "lines.#{name}.sku"}.sample(random)}"]
      when 14 then ["toggle", "#{order}.lines.my line"]
      when 15 then ["set", "#{order}.lines.#{name}", {1, "text", [1]}.sample(random)]
      when 16 then ["set", "#{order}.note.deep", 1]
      else         ["incr", "#{order}.lines.#{name}.count", 1]
      end
    )
  end
  {"batch", value_of(operations), nil}
end

describe "The gate for orders" do
  it "checks whole orders, however they get there" do
    copy = SlotCopy.new(rules).lead
    {
      {good, nil},
      {good.merge({"note" => "é" * 200}), nil},
      {good.merge({"total" => 0, "lines" => {} of String => Int32}), nil},
      {good.merge({"note" => "é" * 201}), "note: note can't be longer than 200"},
      {good.reject("customer"), "invalid: missing field `customer`"},
      {good.reject("lines"), "invalid: missing field `lines`"},
      { {} of String => String, "invalid: missing field `customer`" },
      {5, "invalid: this must be a map"},
      {"text", "invalid: this must be a map"},
      {[1], "invalid: something isn't a map"},
      {good.merge({"more" => 1}), "invalid: unknown field `more`, expected one of `customer`, `state`, `total`, `lines`, `note`"},
      {good.merge({"a.b" => 1}), /^invalid: unknown field `a.b`/},
      {good.merge({"customer" => 5}), "invalid: something isn't a str"},
      {good.merge({"total" => 50.0}), "invalid: something isn't a u64"},
      {good.merge({"total" => -1}), "invalid: something isn't a u64"},
      {good.merge({"state" => "lost"}), "state: state must be new, paid, or sent"},
      {good.merge({"state" => "paid"}), "step: an order starts as new"},
      # Some libraries take these for `new`.
      {good.merge({"state" => {"new" => [] of Int32}}), "invalid: something isn't a str"},
      {good.merge({"state" => {"new" => {} of String => Int32}}), "invalid: something isn't a str"},
      {good.merge({"state" => ["new"]}), "invalid: something isn't a str"},
      {good.merge({"state" => 0}), "invalid: something isn't a str"},
      {good.merge({"total" => 51}), "total: total is 51, but the lines add up to 50"},
      {good.merge({"lines" => {"a" => line(5), "b" => line(0)}}), "count: a line must have a count of at least 1"},
      {good.merge({"lines" => {"a" => line(4_000_000_000, 9_000_000_000_000_000_000)}}), "total: total is 50, but the lines add up to too much"},
      {good.merge({"lines" => {"a" => line(5), "my line" => {"sku" => "s"}}}), "invalid: missing field `count`"},
      {good.merge({"customer" => Time.utc(2030, 1, 1)}), "invalid: customer can't be a timestamp"},
      {good.merge({"lines" => Set{1}}), "invalid: lines can't be a set"},
    }.each do |value, expected|
      value = value_of(value)
      {"orders.1" => value, "orders" => value_of({"1" => value}), "." => value_of({"orders" => {"1" => value}})}.each do |path, whole|
        op = path == "." ? "merge" : "set"
        got = problem(copy, op, path, whole)
        fail "#{op} #{path} #{value}: expected #{expected.inspect}, got #{got.inspect}" unless expected === got
        copy.write("del", "orders") unless expected
      end
    end
    copy.check_copies
  end

  it "checks single fields, whatever changes them" do
    copy = with_order
    sum = ->(number : Int32) { "total: total is #{number}, but the lines add up to 50" }
    {
      {"set", "note", "hello", nil, nil},
      {"set", "note", 5, nil, "invalid: something isn't a str"},
      {"set", "note", "x", {ttl_ms: 1_000_i64}, "expires: note can't expire alone"},
      {"hll.add", "tip", ["a"], nil, "invalid: tip can't be a hll"},
      {"del", "note", nil, nil, nil},
      {"set", "note.deep.er", "x", nil, "invalid: something isn't a str"},
      {"stream.add", "note", "x", nil, "invalid: note can't be a stream"},
      {"bloom.add", "note", ["x"], nil, "invalid: note can't be a bloom"},
      {"incr", "total", 1, nil, sum.call(51)},
      {"decr", "total", 1, nil, sum.call(49)},
      {"incr_float", "total", 0.5, nil, "invalid: something isn't a u64"},
      {"incr", "lines.a.count", 1, nil, "total: total is 50, but the lines add up to 60"},
      {"set", "lines.c", line(0, 0), nil, "count: a line must have a count of at least 1"},
      {"set", "lines.c", line(1, 0), nil, nil},
      {"hll.add", "lines.d.count", ["a"], nil, "invalid: lines.d.count can't be a hll"},
      {"zset.add", "lines.d", [["a", 1]], nil, "invalid: lines.d can't be a zset"},
      {"ts.add", "lines.d", 1.5, {timestamp_ms: 5_i64}, "invalid: lines.d can't be a ts"},
      {"set.add", "lines.d", ["a"], nil, "invalid: lines.d can't be a set"},
      {"list.push", "lines.d", ["a"], nil, "invalid: something isn't a map"},
      {"lease.acquire", "lines.d", "me", {ttl_ms: 1_000_i64}, /^expires: lines.d/},
      {"toggle", "more", nil, nil, /^invalid: unknown field `more`/},
      {"bit.set", "more", 1, {offset: 3_i64}, /^invalid: unknown field `more`/},
      {"del", "lines.c.sku", nil, nil, "invalid: missing field `sku`"},
      {"del", "lines.c", nil, nil, nil},
      {"del", "lines.b", nil, nil, "total: total is 50, but the lines add up to 20"},
      {"del", "customer", nil, nil, "invalid: missing field `customer`"},
      {"del", "state", nil, nil, "invalid: missing field `state`"},
      {"expire", "state", nil, {ttl_ms: 1_000_i64}, "expires: state can't expire alone"},
      {"expire", "customer", nil, {ttl_ms: 1_000_i64}, "expires: customer can't expire alone"},
      {"expire", "lines.a.sku", nil, {idle_ttl_ms: 1_000_i64}, "expires: lines.a.sku can't expire alone"},
      {"merge", ".", {"customer" => "bob"}, nil, nil},
      {"merge", ".", {"customer" => "bob", "tip" => 1}, nil, /^invalid: unknown field `tip`/},
      # All of it may expire, which isn't about any of its fields.
      {"expire", ".", nil, {ttl_ms: 1_000_000_i64}, nil},
      {"set", "note", "soon", nil, nil},
      {"set", "state", "gone", nil, "state: state must be new, paid, or sent"},
      # It would be gone soon, although nobody could delete it.
      {"set", "state", "paid", nil, "kept: only a new order can expire"},
      {"persist", ".", nil, nil, nil},
      {"set", "state", "sent", nil, STEP},
      {"set", "state", "paid", nil, nil},
      {"set", "state", "paid", nil, nil},
      {"expire", ".", nil, {ttl_ms: 1_i64}, "kept: only a new order can expire"},
      {"expire", ".", nil, {idle_ttl_ms: 1_i64}, "kept: only a new order can expire"},
      {"set", "state", "new", nil, STEP},
      {"set", "customer", "eve", nil, PAID},
      {"del", "lines.a", nil, nil, /^total/},
      {"set", "lines.a.sku", "other", nil, PAID},
      {"del", ".", nil, nil, "kept: only a new order can be deleted"},
      {"set", ".", good, nil, STEP},
      {"set", "note", "still possible", nil, nil},
      {"set", "state", "sent", nil, nil},
      {"set", "state", "paid", nil, STEP},
      {"del", "note", nil, nil, nil},
    }.each do |op, path, value, opts, expected|
      got = problem(copy, op, path == "." ? "orders.1" : "orders.1.#{path}", value_of(value), opts)
      fail "#{op} #{path} #{value}: expected #{expected.inspect}, got #{got.inspect}" unless expected === got
    end
    {"orders", "."}.each { |path| problem(copy, "del", path).should eq "kept: only a new order can be deleted" }
    problem(copy, "expire", "orders", nil, {ttl_ms: 1_i64}).should eq "kept: only a new order can expire"
    # A single field can't be the start of an order.
    problem(copy, "set", "orders.2.note", "x").should eq "invalid: missing field `customer`"
    problem(copy, "set", "orders.2.state", "new").should eq "invalid: missing field `customer`"
    copy.check_copies
  end

  it "sees what a batch leaves behind" do
    copy = with_order
    batch = ->(operations : Tremula::Value) { problem(copy, "batch", nil, operations) }
    # What belongs together changes together.
    batch.call(value_of([["incr", "orders.1.lines.a.count", 1], ["incr", "orders.1.total", 10]])).should be_nil
    batch.call(value_of([["incr", "orders.1.total", 10], ["set", "orders.1.lines.c", line(1)]])).should be_nil
    batch.call(value_of([["del", "orders.1.lines.c"], ["incr", "orders.1.total", -9]])).should eq "total: total is 61, but the lines add up to 60"
    # Only the end counts.
    batch.call(value_of([["set", "orders.1.state", "wrong"], ["set", "orders.1.total", 0], ["set", "orders.1.total", 70], ["set", "orders.1.state", "new"]])).should be_nil
    batch.call(value_of([["del", "orders.1"], ["set", "orders.1", good]])).should be_nil
    batch.call(value_of([["del", "orders.1"], ["set", "orders.1.note", "x"]])).should eq "invalid: missing field `customer`"
    # The map that was made for it stays.
    batch.call(value_of([["set", "orders.1.lines.x.sku", "s"], ["del", "orders.1.lines.x.sku"]])).should eq "invalid: missing field `sku`"
    batch.call(value_of([["set", "orders.3.note", "s"], ["del", "orders.3.note"]])).should eq "invalid: missing field `customer`"
    batch.call(value_of([["set", "orders.3.note", "s"], ["del", "orders.3"]])).should be_nil
    batch.call(value_of([["set", "orders.1.state", "paid"], ["set", "orders.1.state", "sent"]])).should eq STEP
    # Paying and changing something at once is fine, because it wasn't paid before.
    batch.call(value_of([["set", "orders.1.state", "paid"], ["set", "orders.1.customer", "bob"]])).should be_nil
    batch.call(value_of([["set", "orders.1.note", "x"], ["set", "orders.1.customer", "eve"]])).should eq PAID
    copy.check_copies
  end

  it "looks at what is there already, which can be repaired" do
    lax = SlotCopy.new(Objects::Classes::NONE).lead
    lax.write("set", "orders", value_of({"a" => good, "b" => good.reject("customer"), "c" => 5, "d" => good.merge({"state" => "sent"}), "e" => good.merge({"total" => 1})}))
    lax.write("expire", "orders.a.customer", nil, {ttl_ms: 1_000_i64})
    copy = SlotCopy.new(rules).lead(from: lax)
    result = copy.slot.inspect_objects(".", nil, 100, 100, copy.now)
    {result.checked, result.refused, result.failed}.should eq({5, 4, 0})
    result.problems.map(&.as(Hash(String, Tremula::Value))["problem"]).should eq [
      "expires: customer can't expire alone", "invalid: missing field `customer`", "invalid: this must be a map", "total: total is 1, but the lines add up to 50",
    ]
    problem(copy, "set", "orders.b.customer", "bob").should be_nil
    problem(copy, "del", "orders.c").should be_nil
    # Nobody is asked when it expires. The next change notices it.
    copy.after(2.seconds).sweep
    copy.get("orders.a.customer").should be_nil
    problem(copy, "set", "orders.a.note", "x").should eq "invalid: missing field `customer`"
    problem(copy, "set", "orders.a.customer", "ann").should be_nil
  end

  it "decides about single lines like it does about the whole order" do
    random = Random.new(1)
    quick, full = SlotCopy.new(rules).lead, SlotCopy.new(rules).lead
    accepted = refused = 0
    # Orders that nobody has checked are among them.
    {quick, full}.each do |copy|
      lax = SlotCopy.new(Objects::Classes::NONE).lead
      lax.write("set", "orders", value_of((0...100).to_h { |i| {"old#{i}", good.merge({"total" => 60})} }))
      copy.lead(2_i64, from: lax)
    end
    6_000.times do |i|
      # Those that are paid or sent don't change much any more.
      order = "orders.#{{"a", "b", "old"}.sample(random)}#{i // 60}"
      op, value, opts = random_change(random, order)
      results = {quick, full}.map do |copy|
        # It doesn't know any more what it has accepted, so it reads everything.
        copy.slot.classes = copy.slot.classes if copy == full
        copy.after(random.rand(30).milliseconds) if copy == quick
        copy.now = quick.now
        copy.sweep if i % 7 == 0
        result = copy.try(op, op == "batch" ? nil : order, value, opts)
        # If there are several problems, which one is found first depends on the order of a map.
        result.is_a?(Tremula::ClientError) ? result.message.not_nil!.partition("REFUSED invalid")[1].presence || result.message : result
      end
      fail "#{i}: #{op} #{order} #{value} #{opts}: #{results[0].inspect}, but #{results[1].inspect}" unless results[0] == results[1]
      results[0].is_a?(String) ? (refused += 1) : (accepted += 1)
      quick.state.should eq full.state if i % 100 == 0
    end
    quick.state.should eq full.state
    accepted.should be > 1_000
    refused.should be > 1_000
    quick.check_copies
  end

  it "doesn't read all lines when one changes" do
    limits = Objects::Limits.new(instructions: 500_000_u64, time: 1.second)
    classes = Objects::Classes.new.tap(&.add(Objects::ObjectClass.new(Objects::Pattern.new("orders.*"), ORDER, limits, "order")))
    copy = SlotCopy.new(classes).lead
    copy.write("set", "orders.1", value_of(good))
    more = ->(from : Int32, count : Int32) do
      lines = (from...from + count).map { |i| ["set", "orders.1.lines.l#{i}", line(1)] }
      value_of(lines.map { |operation| value_of(operation) } + [value_of(["incr", "orders.1.total", count * 10])])
    end
    # Until it is too long to be read within these limits.
    11.times { |i| copy.write("batch", nil, more.call(i * 40, 40)) }
    copy.write("batch", nil, more.call(440, 58))
    copy.write("set", "orders.1.note", "long")
    # It has to be possible to read all of it, because that may become necessary.
    problem(copy, "batch", nil, more.call(498, 1)).should eq "lines: an order can't have more than 500 lines"
    copy.slot.classes = classes
    copy.refused("set", "orders.1.note", "longer").should eq "GATEFAILED"
    copy.slot.classes = rules
    problem(copy, "set", "orders.1.note", "longer").should be_nil
  end

  it "stands up to large and deep values" do
    copy = with_order
    many = ->(size : Int32) { value_of(good.merge({"total" => size * 10, "lines" => (0...size).to_h { |i| {"l#{i}", line(1)} }})) }
    problem(copy, "set", "orders.2", many.call(500)).should be_nil
    problem(copy, "del", "orders.2.lines.l7").should eq "total: total is 5000, but the lines add up to 4990"
    before = copy.state
    problem(copy, "set", "orders.3", many.call(100_000)).should eq "lines: an order can't have more than 500 lines"
    copy.state.should eq before
    deep = value_of({"a" => 1})
    60.times { deep = value_of({"a" => deep}) }
    problem(copy, "set", "orders.1.lines.x", deep).not_nil!.should start_with "invalid: "
    # It still works after that.
    problem(copy, "set", "orders.1.state", "paid").should be_nil
  end
end
