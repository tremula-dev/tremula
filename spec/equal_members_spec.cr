require "spec"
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

# 1 and 1.0 are the same member. What is there stays as it is, until it is removed.
describe "members that are equal, but not the same" do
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
    copy.state.should eq before
  end

  it "are the same everywhere, whatever happens to them" do
    random = Random.new(5)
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
