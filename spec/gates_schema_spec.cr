require "spec"
require "../src/tremula-server"
require "./objects/slot_copy"

private alias Objects = Tremula::Objects

private ORDER = <<-JSON
  {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "An order",
    "type": "object",
    "required": ["state", "customer"],
    "additionalProperties": false,
    "properties": {
      "state": {"enum": ["new", "paid", "sent"]},
      "customer": {"type": "string", "minLength": 2, "maxLength": 5, "pattern": "^[a-zé]+$"},
      "total": {"type": "integer", "minimum": 0, "exclusiveMaximum": 1000},
      "total2": {"type": "integer"},
      "weight": {"type": "number", "exclusiveMinimum": 0, "multipleOf": 0.5},
      "gift": {"type": "boolean"},
      "version": {"const": 2},
      "address": {"$ref": "#/$defs/address"},
      "former": {"type": "object", "additionalProperties": {"$ref": "#/$defs/address"}, "maxProperties": 2},
      "items": {"type": "array", "minItems": 1, "maxItems": 3, "uniqueItems": true,
                "items": {"type": "object", "required": ["sku"], "properties": {"sku": {"type": "string"}, "n": {"type": "integer"}}}},
      "tags": {"x-type": "set", "maxItems": 2, "items": {"type": "string"}},
      "log": {"x-type": "stream", "maxItems": 2},
      "ranks": {"x-type": "zset", "minItems": 1},
      "at": {"x-type": "timestamp"},
      "blob": {"x-type": ["bytes", "string"], "maxLength": 3},
      "extra": true,
      "parent": {"$ref": "#"},
      "counters": {"type": "object", "minProperties": 1, "patternProperties": {"^n_": {"type": "integer"}, "^t_": {"type": "string"}}, "additionalProperties": false}
    },
    "$defs": {
      "address": {"type": "object", "required": ["city"], "properties": {"city": {"type": "string"}, "zip": {"type": "string", "pattern": "^[0-9]{4}$"}}}
    }
  }
  JSON

private def with_schema(text : String, pattern = "orders.*", report = false) : Objects::Classes
  limits = Objects::Limits.new(time: 200.milliseconds)
  Objects::Classes.new.tap { |all| all.add(Objects::ObjectClass.new(Objects::Pattern.new(pattern), Objects::Schema.component, limits, "order", text.to_slice), report) }
end

private def value_of(pairs) : Tremula::Value
  Tremula::ValueHelpers.coerce(pairs)
end

# What the schema says about a write, or nil. That shouldn't leave anything.
private def problem(copy : SlotCopy, op : String, path : String?, value : Tremula::Value = nil, opts = nil) : String?
  before = copy.state
  error = copy.try(op, path, value, opts).as?(Tremula::ClientError) || return nil
  copy.state.should eq before
  fail "#{op} #{path}: #{error.message}" unless error.code == "REFUSED"
  error.message.not_nil!.lchop("REFUSED ").partition(" (gate")[0]
end

private def with_order : SlotCopy
  copy = SlotCopy.new(with_schema(ORDER)).lead
  copy.write("set", "orders.1", value_of({"state" => "new", "customer" => "ann"}))
  copy
end

describe "The schema gate" do
  it "checks whole objects" do
    copy = SlotCopy.new(with_schema(ORDER)).lead
    good = {"state" => "new", "customer" => "ann"}
    {
      {good, nil},
      {good.merge({"total" => 5, "weight" => 1.5, "gift" => true, "version" => 2, "extra" => {"any" => [1, "x"]}}), nil},
      {good.merge({"address" => {"city" => "Oslo", "zip" => "0150", "note" => 1}, "items" => [{"sku" => "a"}, {"sku" => "b", "n" => 2}]}), nil},
      {good.merge({"parent" => good.merge({"parent" => good})}), nil},
      {good.merge({"counters" => {"n_a" => 1, "t_b" => "x"}}), nil},
      {1, "type: the object must be an object, not an integer"},
      { {"state" => "new"}, "required: customer is missing" },
      { {} of String => String, "required: state is missing" },
      {good.merge({"state" => "lost"}), %(enum: state must be "new" or "paid" or "sent")},
      {good.merge({"state" => {"new" => 1}}), %(enum: state must be "new" or "paid" or "sent")},
      {good.merge({"customer" => "a"}), "length: customer must be at least 2 long"},
      {good.merge({"customer" => "éééééé"}), "length: customer can't be longer than 5"},
      {good.merge({"customer" => "ééééé"}), nil},
      {good.merge({"customer" => "Ann"}), "pattern: customer must match ^[a-zé]+$"},
      {good.merge({"customer" => 5}), "type: customer must be text, not an integer"},
      {good.merge({"total" => -1}), "range: total must be at least 0"},
      {good.merge({"total" => 1000}), "range: total must be less than 1000"},
      {good.merge({"total" => 999}), nil},
      {good.merge({"total" => 1.5}), "type: total must be an integer, not a number with a fraction"},
      {good.merge({"weight" => 0}), "range: weight must be more than 0"},
      {good.merge({"weight" => 1.2}), "range: weight must be a multiple of 0.5"},
      {good.merge({"weight" => Float64::NAN}), "range: weight isn't a number"},
      {good.merge({"gift" => "yes"}), "type: gift must be a truth value, not text"},
      {good.merge({"version" => 3}), "enum: version must be 2"},
      {good.merge({"version" => 2.0}), nil},
      {good.merge({"unheard" => 1}), "unknown-field: unheard is not in the schema"},
      {good.merge({"address" => {"zip" => "0150"}}), "required: address.city is missing"},
      {good.merge({"address" => {"city" => "Oslo", "zip" => "x"}}), "pattern: address.zip must match ^[0-9]{4}$"},
      {good.merge({"former" => {"a" => {"city" => "A"}, "b" => {"zip" => "0150"}}}), "required: former.b.city is missing"},
      {good.merge({"former" => {"a" => {"city" => "A"}, "b" => {"city" => "A"}, "c" => {"city" => "A"}}}), "count: former can't have more than 2 entries"},
      {good.merge({"items" => [] of Int32}), "count: items must have at least 1 entries, not 0"},
      {good.merge({"items" => [{"sku" => "a"}, {"n" => 1}]}), "required: items[1].sku is missing"},
      {good.merge({"items" => [{"sku" => "a"}, 5]}), "type: items[1] must be an object, not an integer"},
      {good.merge({"items" => [{"sku" => "a"}, {"sku" => "a"}]}), "unique: items has the same item more than once"},
      {good.merge({"items" => {"0" => 1}}), "type: items must be an array, not an object"},
      {good.merge({"tags" => ["a"]}), "type: tags must be a set, not an array"},
      {good.merge({"blob" => "abcd"}), "length: blob can't be longer than 3"},
      {good.merge({"at" => "now"}), "type: at must be a timestamp, not text"},
      {good.merge({"parent" => {"state" => "new"}}), "required: parent.customer is missing"},
      {good.merge({"counters" => {} of String => Int32}), "count: counters must have at least 1 entries, not 0"},
      {good.merge({"counters" => {"n_a" => "x"}}), "type: counters.n_a must be an integer, not text"},
      {good.merge({"counters" => {"other" => 1}}), "unknown-field: counters.other is not in the schema"},
    }.each do |value, expected|
      value = value_of(value)
      {"orders.1" => value, "orders" => value_of({"1" => value}), "." => value_of({"orders" => {"1" => value}})}.each do |path, whole|
        op = path == "." ? "merge" : "set"
        got = problem(copy, op, path, whole)
        fail "#{op} #{path} #{value}: expected #{expected.inspect}, got #{got.inspect}" unless got == expected
        copy.write("del", "orders") unless expected
      end
    end
    copy.check_copies
  end

  it "checks single fields, whatever changes them" do
    copy = with_order
    {
      {"set", "state", "paid", nil},
      {"set", "state", "gone", %(enum: state must be "new" or "paid" or "sent")},
      {"set", "nothing", 1, "unknown-field: nothing is not in the schema"},
      {"set", "nothing.at.all", 1, "unknown-field: nothing is not in the schema"},
      {"del", "nothing", nil, nil},
      {"del", "state", nil, "required: state can't be missing"},
      {"incr", "total", 999, nil},
      {"incr", "total", 1, "range: total must be less than 1000"},
      {"decr", "total", 1000, "range: total must be at least 0"},
      {"incr_float", "weight", 0.5, nil},
      {"incr_float", "weight", 0.25, "range: weight must be a multiple of 0.5"},
      {"incr_float", "weight", -0.5, "range: weight must be more than 0"},
      {"toggle", "gift", nil, nil},
      {"set.add", "tags", ["a", "b"], nil},
      {"set.add", "tags", ["c"], "count: tags can't have more than 2 entries"},
      {"set.rem", "tags", ["a"], nil},
      {"set.add", "tags", [1], "type: tags[1] must be text, not an integer"},
      {"set.add", "items", [1], "type: items must be an array, not a set"},
      {"stream.add", "log", "one", nil},
      {"stream.add", "log", "two", nil},
      {"stream.add", "log", "three", "count: log can't have more than 2 entries"},
      {"stream.add", "items", "one", "type: items must be an array, not a stream"},
      {"zset.add", "ranks", [["a", 1]], nil},
      {"zset.rem", "ranks", ["a"], "count: ranks must have at least 1 entries, not 0"},
      {"zset.add", "former", [["a", 1]], "type: former must be an object, not a sorted set"},
      {"bloom.add", "former", ["a"], "type: former must be an object, not a Bloom filter"},
      {"hll.add", "former", ["a"], "type: former must be an object, not a HyperLogLog"},
      {"hll.add", "total2", ["a"], "type: total2 must be an integer, not a HyperLogLog"},
      {"ts.add", "former", 1.5, "type: former must be an object, not a time series"},
      {"list.push", "items", [{"sku" => "a"}], nil},
      {"list.push", "items", [{"sku" => "a"}], "unique: items has the same item more than once"},
      {"list.push", "items", [{"n" => 1}], "required: items[1].sku is missing"},
      {"list.push", "items", [{"sku" => "b"}, {"sku" => "c"}], nil},
      {"list.push", "items", [{"sku" => "d"}], "count: items can't have more than 3 entries"},
      {"set", "items[0].sku", 7, "type: items[0].sku must be text, not an integer"},
      {"set", "items[0].sku", "b", "unique: items has the same item more than once"},
      {"del", "items[-1].sku", nil, "required: items[2].sku is missing"},
      {"list.pop", "items", nil, nil},
      {"set", "address.zip", "0150", "required: address.city is missing"},
      {"set", "address.city", "Oslo", nil},
      {"set", "address.zip", "0150", nil},
      {"del", "address.city", nil, "required: address.city can't be missing"},
      {"merge", "address", {"zip" => "1"}, "pattern: address.zip must match ^[0-9]{4}$"},
      {"set", "address", 1, "type: address must be an object, not an integer"},
      {"del", "address", nil, nil},
      {"set", "former.a.city", "A", nil},
      {"set", "former.b.city", "B", nil},
      {"set", "former.c.city", "C", "count: former can't have more than 2 entries"},
      {"del", "former.a", nil, nil},
      {"set", "former.c.zip", "0150", "required: former.c.city is missing"},
      {"set", "parent.state", "new", "required: parent.customer is missing"},
      {"set", "counters.n_a", 1, nil},
      {"incr", "counters.n_a", 1, nil},
      {"set", "counters.n_a", "x", "type: counters.n_a must be an integer, not text"},
      {"del", "counters.n_a", nil, "count: counters must have at least 1 entries, not 0"},
      {"set", "extra.what.ever", 1, nil},
      {"lease.acquire", "extra.lease", "me", nil},
      {"lease.acquire", "former.a", "me", "required: former.a.city is missing"},
      # All of it, as one value, with a stream and the like in it.
      {"merge", ".", {"total" => 5}, nil},
      {"zset.add", "ranks", [["b", 1], ["c", 1], ["d", 1]], nil},
      {"merge", ".", {"total" => 5, "customer" => "XX"}, "pattern: customer must match ^[a-zé]+$"},
      {"del", ".", nil, nil},
    }.each do |op, path, value, expected|
      opts = case op
             when "lease.acquire" then {ttl_ms: 1_000_i64}
             when "ts.add"        then {timestamp_ms: 5_i64}
             end
      got = problem(copy, op, path == "." ? "orders.1" : "orders.1.#{path}", value_of(value), opts)
      fail "#{op} #{path} #{value}: expected #{expected.inspect}, got #{got.inspect}" unless got == expected
    end
    copy.get("orders.1").should be_nil
    copy.check_copies
  end

  it "sees what a batch leaves behind" do
    copy = with_order
    batch = ->(operations : Tremula::Value) { problem(copy, "batch", nil, operations) }
    # Only the end counts.
    batch.call(value_of([["set", "orders.1.state", "wrong"], ["set", "orders.1.state", "paid"]])).should be_nil
    batch.call(value_of([["del", "orders.1"], ["set", "orders.1.state", "paid"], ["set", "orders.1.customer", "bob"]])).should be_nil
    batch.call(value_of([["del", "orders.1"], ["set", "orders.1.state", "paid"]])).should eq "required: customer is missing"
    # The map that was made for it stays.
    batch.call(value_of([["set", "orders.1.address.x", 1], ["del", "orders.1.address.x"]])).should eq "required: address.city is missing"
    batch.call(value_of([["set", "orders.1.other.x", 1], ["del", "orders.1.other.x"]])).should eq "unknown-field: other is not in the schema"
    batch.call(value_of([["set", "orders.2.address.x", 1], ["del", "orders.2.address.x"]])).should eq "required: address.city is missing"
    batch.call(value_of([["set", "orders.2.extra.x", 1], ["del", "orders.2.extra.x"]])).should eq "required: state is missing"
    batch.call(value_of([["set", "orders.3.address.x", 1], ["del", "orders.3"]])).should be_nil
    copy.write("del", "orders.1.address.city") rescue nil
    copy.write("set", "orders.1.address", value_of({"city" => "A"}))
    batch.call(value_of([["del", "orders.1.address"], ["set", "orders.1.address.zip", "0150"]])).should eq "required: address.city is missing"
    batch.call(value_of([["set", "orders.1.address.zip", "0150"], ["del", "orders.1.address.city"]])).should eq "required: address.city can't be missing"
    copy.check_copies
  end

  it "isn't misled by keys that look like paths" do
    schema = %({"type": "object", "properties": {"a.b": {"type": "array"}, "a": {"type": "object", "properties": {"b": {"x-type": "stream"}}}, "first name": {"type": "string"}}, "additionalProperties": false})
    copy = SlotCopy.new(with_schema(schema)).lead
    problem(copy, "set", "orders.1", value_of({"a.b" => [1], "first name" => "x"})).should be_nil
    problem(copy, "stream.add", "orders.1.a.b", "x").should be_nil
    problem(copy, "merge", "orders", value_of({"1" => {"a.b" => [2]}})).should be_nil
    problem(copy, "merge", "orders.1", value_of({"a.b" => 1})).should eq "type: a.b must be an array, not an integer"
    problem(copy, "merge", "orders.1", value_of({"a.c" => 1})).should eq "unknown-field: a.c is not in the schema"
    problem(copy, "merge", "orders.1", value_of({"first name" => 1})).should eq "type: first name must be text, not an integer"
    copy.check_copies
  end

  it "tells apart what reads the same" do
    copy = SlotCopy.new(with_schema(%({"type": "object", "additionalProperties": {"type": "object", "properties": {"n": {"type": "integer"}, "l": {"type": "array"}, "m": {"type": "object"}, "b": {"x-type": "bytes"}}}}))).lead
    {
      {"hll.add", "n", ["a"], nil, "n must be an integer, not a HyperLogLog"},
      {"stream.add", "l", "x", nil, "l must be an array, not a stream"},
      {"ts.add", "l", 1.5, {timestamp_ms: 5_i64}, "l must be an array, not a time series"},
      {"zset.add", "l", [["a", 1]], nil, "l must be an array, not a sorted set"},
      {"bloom.add", "m", ["a"], nil, "m must be an object, not a Bloom filter"},
      {"zset.add", "m", [["a", 1]], nil, "m must be an object, not a sorted set"},
      {"bloom.add", "b", ["a"], nil, "b must be bytes, not a Bloom filter"},
    }.each do |op, name, value, opts, expected|
      # What leads there is new, so all of it is read as one value.
      problem(copy, op, "orders.1.deep.#{name}", value_of(value), opts).should eq "type: deep.#{expected}"
      copy.write("set", "orders.2.deep", value_of({} of String => Int32))
      problem(copy, op, "orders.2.deep.#{name}", value_of(value), opts).should eq "type: deep.#{expected}"
    end
  end

  it "counts what is in a stream and the like, however it is read" do
    limits = {"log" => "stream", "ranks" => "zset", "series" => "ts", "tags" => "set"}.map { |name, kind| %("#{name}": {"x-type": "#{kind}", "maxItems": 1}) }.join(",")
    copy = SlotCopy.new(with_schema(%({"type": "object", "properties": {"in": {"type": "object", "properties": {#{limits}}}}}))).lead
    lax = SlotCopy.new(Objects::Classes::NONE).lead
    {
      "log"    => ->(to : SlotCopy, i : Int32) { to.try("stream.add", "orders.1.in.log", i.to_i64) },
      "ranks"  => ->(to : SlotCopy, i : Int32) { to.try("zset.add", "orders.1.in.ranks", value_of([["m#{i}", 1]])) },
      "series" => ->(to : SlotCopy, i : Int32) { to.try("ts.add", "orders.1.in.series", 1.5, {timestamp_ms: i.to_i64}) },
      "tags"   => ->(to : SlotCopy, i : Int32) { to.try("set.add", "orders.1.in.tags", value_of(["m#{i}"])) },
    }.each do |name, add|
      copy.write("del", "orders")
      add.call(copy, 1).should_not be_a Tremula::ClientError
      # Part of a whole object that is checked.
      problem(copy, "merge", "orders.1.in", value_of({"x" => 1})).should be_nil
      add.call(copy, 2).as(Tremula::ClientError).message.not_nil!.should start_with "REFUSED count: in.#{name} can't have more than 1 entries"
      lax.write("del", "orders")
      2.times { |i| add.call(lax, i).should_not be_a Tremula::ClientError }
      strict = SlotCopy.new(copy.slot.classes).lead(from: lax)
      problem(strict, "expire", "orders.1", nil, {ttl_ms: 5_000_i64}).should eq "count: in.#{name} can't have more than 1 entries"
    end
  end

  it "doesn't mind what expires, but notices it with the next write to the same thing" do
    copy = with_order
    copy.write("expire", "orders.1.customer", nil, {ttl_ms: 1_000_i64})
    copy.after(2.seconds).sweep
    copy.get("orders.1").should eq value_of({"state" => "new"})
    problem(copy, "set", "orders.1.state", "paid").should be_nil
    problem(copy, "set", "orders.1", value_of({"state" => "new"})).should eq "required: customer is missing"
  end

  it "checks what is there already" do
    lax = SlotCopy.new(Objects::Classes::NONE).lead
    lax.write("set", "orders", value_of({"a" => {"state" => "new", "customer" => "ann"}, "b" => {"state" => "new"}, "c" => 5}))
    copy = SlotCopy.new(with_schema(ORDER)).lead(from: lax)
    result = copy.slot.inspect_objects(".", nil, 100, 100, copy.now)
    {result.checked, result.refused, result.failed}.should eq({3, 2, 0})
    result.problems.map(&.as(Hash(String, Tremula::Value))["problem"]).should eq ["required: customer is missing", "type: the object must be an object, not an integer"]
    # They can be repaired step by step, as long as each step is right.
    problem(copy, "set", "orders.b.customer", "bob").should be_nil
    problem(copy, "del", "orders.c").should be_nil
  end

  it "stands up to large and deep values" do
    schema = %({"type": "object", "properties": {"list": {"type": "array", "items": {"type": "integer"}}}, "additionalProperties": {"$ref": "#"}})
    copy = SlotCopy.new(with_schema(schema)).lead
    copy.write("set", "orders.1.list", value_of(Array.new(10_000) { |i| i }))
    problem(copy, "list.push", "orders.1.list", value_of(["x"])).should eq "type: list[10000] must be an integer, not text"
    deep = value_of({"a" => {} of String => Int32})
    60.times { deep = value_of({"a" => deep}) }
    problem(copy, "set", "orders.2", deep).should be_nil
    # Regular expressions take no longer for texts that are made for that.
    evil = SlotCopy.new(with_schema(%({"type": "object", "properties": {"a": {"type": "string", "pattern": "^(a+)+$"}}}))).lead
    problem(evil, "set", "orders.1.a", "#{"a" * 5_000}!").should eq "pattern: a must match ^(a+)+$"
  end

  it "has to understand all of the schema" do
    {
      "nonsense"                                                         => "this isn't JSON",
      "[]"                                                               => "a schema must be an object",
      %({"type": "string"})                                              => "must be one of an object",
      %({"type": "thing"})                                               => %(there is no type "thing"),
      %({"properties": {"a": {"oneOf": []}}})                            => "#/properties/a: oneOf isn't supported",
      %({"properties": {"a": {"format": "email"}}})                      => "format isn't supported",
      %({"properties": {"a": {"$ref": "http://example.com/x"}}})         => "must lead to something in the same file",
      %({"properties": {"a": {"$ref": "#/$defs/x"}}})                    => "there is nothing at #/$defs/x",
      %({"$ref": "#"})                                                   => "leads nowhere",
      %({"properties": {"a": {"$ref": "#", "minimum": 1}}})              => "nothing can be added to a $ref",
      %({"properties": {"a": {"pattern": "["}}})                         => "is not a regular expression",
      %({"properties": {"a": {"minimum": "1"}}})                         => "minimum must be a number",
      %({"properties": {"a": {"minItems": 1}}})                          => "need the type array",
      %({"properties": {"a": {"x-type": "stream", "items": true}}})      => "need the type array, or the x-type set",
      %({"properties": {"a": {"x-type": "bloom", "maxItems": 1}}})       => "an x-type that has items",
      %({"minProperties": 1})                                            => "need the type object",
      %({"required": ["a"], "additionalProperties": false})              => "a is required, but not in properties",
      %({"properties": {"ab": true}, "patternProperties": {"^a": true}}) => "matches patternProperties, too",
      %({"properties": {"a": {"enum": [[1]]}}})                          => "can only have texts",
      %({"properties": {"a": {"multipleOf": 0}}})                        => "more than 0",
    }.each do |schema, message|
      expect_raises(Objects::Failure, message) { with_schema(schema) }
    end
    copy = SlotCopy.new(with_schema(%({"patternProperties": {"^a": true, "b$": {"type": "string"}}}))).lead
    problem(copy, "set", "orders.1.ab", 1_i64).should eq %(ambiguous: "ab" matches more than one of patternProperties)
  end
end
