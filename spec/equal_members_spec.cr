require "spec"
require "big"
require "./objects/exact"
require "./objects/random_writes"
require "./objects/slot_copy"

private def value_of(pairs) : Tremula::Value
  Tremula::ValueHelpers.coerce(pairs)
end

private def batch(copy : SlotCopy, *operations) : Tremula::Commands::Response
  copy.try("batch", nil, value_of(operations.to_a))
end

# What there is, in its order.
private def members(copy : SlotCopy, path : String) : Array(String)
  list = Array(String).new
  case value = copy.get(path)
  when Set(Tremula::Value) then value.each { |member| list << member.inspect }
  when Array(Tremula::Value)
    value.each { |item| item.as(Hash(String, Tremula::Value)).tap { |entry| list << "#{entry["member"].inspect}:#{entry["score"].inspect}" } }
  end
  list
end

private def filled : SlotCopy
  copy = SlotCopy.new(Tremula::Objects::Classes::NONE).lead
  copy.write("set.add", "set", value_of([1, 2, [3], 4]))
  copy.write("zset.add", "zset", value_of([[1, 5], [2, 6], [[3], 6]]))
  copy.write("set", "text", "x")
  copy
end

private def one(value : Tremula::Value) : Array(Tremula::Value)
  Array(Tremula::Value).new << value
end

# Each with a score of 1.
private def scored(members : Array(Tremula::Value)) : Array(Tremula::Value)
  pairs = Array(Tremula::Value).new
  members.each { |member| pairs << (one(member) << 1_i64) }
  pairs
end

private def shuffled(values : Array(Tremula::Value), random : Random) : Array(Tremula::Value)
  result = Array(Tremula::Value).new
  (0...values.size).to_a.shuffle(random).each { |i| result << values[i] }
  result
end

# 1 and 1.0 are the same member. What is there stays as it is, until it is removed.
describe "members that are equal, but not the same" do
  it "are the same or not, however large the set is" do
    values = Array(Tremula::Value).new
    {2_i64 ** 53, -(2_i64 ** 53), 2_i64 ** 62, 0_i64, Int64::MAX - 2, Int64::MIN + 2}.each do |number|
      (-2..2).each { |i| values << number + i << (number + i).to_f64 }
    end
    values.size.times { |i| values << one(values[i]) }
    values.each do |stored|
      sizes = {0, 7, 30}.map do |others|
        copy = SlotCopy.new(Tremula::Objects::Classes::NONE).lead
        all = Array(Tremula::Value).new
        others.times { |i| all << "x#{i}" }
        all << stored
        copy.write("set.add", "set", all)
        copy.write("zset.add", "zset", scored(all))
        copy
      end
      values.each do |other|
        a, b = {stored, other}.map { |value| number = value.is_a?(Array) ? value[0] : value; number.as(Int64 | Float64).to_big_r }
        same = a == b && stored.is_a?(Array) == other.is_a?(Array)
        sizes.each do |copy|
          copy.read("set.is_member", "set", other).should eq same
          copy.read("zset.score", "zset", other).should eq(same ? 1.0 : nil)
          copy.read("zset.rank", "zset", other).nil?.should eq !same
        end
      end
    end
  end

  it "are counted in the same way by a batch, whether it fails or not" do
    number = 2_i64 ** 53
    {0, 20}.each do |others|
      copy = filled
      copy.write("set.add", "s", value_of((0...others).map { |i| "x#{i}" } + ["y", number + 1]))
      copy.write("zset.add", "z", value_of((0...others).map { |i| ["x#{i}", 1] } + [["y", 1], [number + 1, 1]]))
      before = {members(copy, "s"), members(copy, "z")}
      copy.write("set.rem", "s", value_of([number.to_f64])).should eq 0
      batch(copy, {"set.rem", "s", [number.to_f64]}, {"zset.rem", "z", [number.to_f64]}).as(Hash(String, Tremula::Value))["results"].should eq [0, 0]
      batch(copy, {"set.rem", "s", [number.to_f64]}, {"incr", "text", 1}).should be_a Tremula::WrongTypeError
      grown = (0...10).map { |i| ["z#{i}", 1] } + [[number.to_f64, 5]]
      batch(copy, {"zset.add", "z", grown}, {"set.add", "s", grown}, {"incr", "text", 1}).should be_a Tremula::WrongTypeError
      {members(copy, "s"), members(copy, "z")}.should eq before
      copy.read("set.card", "s").should eq others + 2
      copy.write("set.add", "s", value_of([number.to_f64])).should eq 1
      copy.write("zset.add", "z", value_of([[number.to_f64, 1]])).should eq 1
      copy.read("zset.card", "z").should eq others + 3
      copy.check_copies
    end
  end

  it "are in one order, whatever they are, and with whatever offset a time was given" do
    zone = Time::Location.fixed(7200)
    late, early = Time.utc(2030, 1, 1), Time.utc(2029, 12, 31, 23)
    # 22:30 in UTC, but later than both by its text.
    offset = Time.local(2030, 1, 1, 0, 30, location: zone)
    mixed = value_of([offset, early, late, late + 5.milliseconds, "2029-12-31 22:45:00 UTC", "2030-01-01 00:00:00 UTC"]).as(Array(Tremula::Value))
    nested = Array(Tremula::Value).new << value_of({"at" => offset}) << value_of({"at" => early})
    mixed.each { |member| nested << one(member) }
    random = Random.new(3)
    orders = Set(Array(String)).new
    {mixed, nested}.each do |all|
      orders.clear
      60.times do
        copy = filled
        copy.write("zset.add", "z", scored(shuffled(all, random)))
        # Also of what the replica has got from the log or a snapshot.
        copy.check_copies
        orders << copy.get("z").as(Array(Tremula::Value)).map { |item| Tremula::Wire::Codec.encode_value(item).hexstring }
        shuffled(all, random).each { |member| copy.write("zset.rem", "z", one(member)).should eq 1 }
        copy.read("zset.card", "z").should eq 0
        copy.get("z").as?(Array(Tremula::Value)).try(&.should(be_empty))
      end
      orders.size.should eq 1
    end
  end

  it "are put back as they were" do
    copy = filled
    before = {members(copy, "set"), members(copy, "zset")}
    [
      {"set.rem", "set", [[3.0], 2.0, 1.0]}, {"set.add", "set", [1.0, 5.0]},
      {"zset.rem", "zset", [1.0, [3.0]]}, {"zset.add", "zset", [[2.0, 9], [7.0, 1]]},
    ].each do |write|
      batch(copy, write, {"incr", "text", 1}).should be_a Tremula::WrongTypeError
      {members(copy, "set"), members(copy, "zset")}.should eq before
      copy.check_copies
    end
    batch(copy, {"zset.incr", "zset", 2.0, {"delta" => 5.0}}, {"set.rem", "set", [1.0]}, {"set.add", "set", [1.0]}, {"incr", "text", 1}).should be_a Tremula::WrongTypeError
    {members(copy, "set"), members(copy, "zset")}.should eq before
  end

  it "are found by each other" do
    copy = filled
    copy.write("zset.rem", "zset", value_of([1.0]))
    members(copy, "zset").should eq ["2:6.0", "[3]:6.0"]
    copy.write("zset.add", "zset", value_of([[2.0, 9]]))
    copy.write("zset.incr", "zset", value_of([3.0]), {delta: 1.5})
    members(copy, "zset").should eq ["[3]:7.5", "2:9.0"]
    copy.read("zset.rank", "zset", 2.0).should eq 1
    copy.read("zset.card", "zset").should eq 2
    copy.write("zset.add", "zset", value_of([[{"a" => 1, "b" => 2}, 1]]))
    copy.write("zset.rem", "zset", value_of([{"b" => 2, "a" => 1}]))
    copy.read("zset.card", "zset").should eq 2
    members(copy, "zset").size.should eq 2
    copy.write("set.add", "set", value_of([1.0, 2.0]))
    copy.write("set.rem", "set", value_of([4.0]))
    members(copy, "set").should eq ["1", "2", "[3]"]
    copy.check_copies
  end

  it "stay as they are in large sets, too" do
    copy = filled
    copy.write("set.add", "set", value_of((0...100).to_a))
    before = members(copy, "set")
    copy.write("set.add", "set", value_of([1.0, 50.0, [3.0]])).should eq 0
    members(copy, "set").should eq before
    copy.check_copies
  end

  it "are in the order of time, even within a second" do
    copy = filled
    times = {5, 1, 3}.map { |n| Time.utc(2030, 1, 1, nanosecond: n * 1_000_000) }
    copy.write("zset.add", "times", value_of(times.to_a.map { |time| [time, 1] }))
    before = copy.get("times").to_s
    batch(copy, {"zset.rem", "times", [times[2]]}, {"incr", "text", 1}).should be_a Tremula::WrongTypeError
    copy.get("times").to_s.should eq before
    copy.check_copies
  end

  it "can't be NaN, which nobody could remove" do
    copy = filled
    before = copy.state
    nan = Float64::NAN
    copy.refused("set.add", "set", value_of([1, nan])).should eq "BADREQUEST"
    copy.refused("set.add", "fresh", value_of([[1, [nan]]])).should eq "BADREQUEST"
    copy.refused("zset.add", "zset", value_of([[{"a" => nan}, 1]])).should eq "BADREQUEST"
    copy.refused("zset.incr", "zset", nan, {delta: 1.0}).should eq "BADREQUEST"
    set, within = Set(Tremula::Value).new, Set(Tremula::Value).new
    set << 1_i64 << nan
    within << one(nan)
    values = one(set) << within << one(set)
    values << value_of({"a" => 1, "b" => one(set)})
    values.each do |value|
      {"set", "merge"}.each do |op|
        {"fresh", "map", "map.b", "set"}.each { |path| copy.refused(op, path, value).should eq "BADREQUEST" }
      end
      copy.refused("list.push", "list", one(1_i64) << value).should eq "BADREQUEST"
      copy.refused("stream.add", "stream", value).should eq "BADREQUEST"
      copy.refused("set.add", "set", one(value)).should eq "BADREQUEST"
      copy.refused("zset.add", "zset", scored(one(value))).should eq "BADREQUEST"
      copy.refused("zset.incr", "zset", value, {delta: 1.0}).should eq "BADREQUEST"
    end
    # Elsewhere, it is just a value.
    copy.state.should eq before
    copy.write("set", "map", value_of({"a" => [nan]}))
  end

  it "are the same everywhere, whatever happens to them" do
    random = Random.new(ENV["SEED"]?.try(&.to_i) || 5)
    writes = RandomWrites.new(random)
    copy = filled
    operations = %w[set.add set.rem zset.add zset.rem zset.incr zset.pop_min zset.pop_max list.push list.pop merge set]
    failed = 0
    600.times do |i|
      requests = Array.new(random.rand(1..5)) do
        op = operations.sample(random)
        writes.request(op, op.in?("merge", "set") ? "map.#{%w[a b].sample(random)}" : op.partition('.')[0]).to_value.as(Tremula::Value)
      end
      fail = random.rand(3) == 0
      requests << value_of(["incr", "text", 1]) if fail
      before = copy.state
      response = copy.try("batch", nil, requests)
      if response.is_a?(Tremula::ClientError)
        failed += 1
        copy.state.should eq before
      end
      copy.check_copies if i % 20 == 0
    end
    failed.should be_close(200, 60)
    copy.check_copies
  end
end
