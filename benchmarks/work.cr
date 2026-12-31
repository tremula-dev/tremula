# How long a call takes that uses up all of its limit, for each function that a component can call:
#
#     crystal run --release -Dexecution_context benchmarks/work.cr
#
# None of these should take much longer than another, because that is what a slot can be held up for. If one does,
# its cost in `Objects::Work` is too low.
require "../spec/objects/slot_copy"

alias Objects = Tremula::Objects

GATEKEEPER = {{ read_file("#{__DIR__}/../spec/objects/gatekeeper.wasm") }}.to_slice
PROBE      = {{ read_file("#{__DIR__}/../spec/objects/probe.wasm") }}.to_slice
ROUNDS     = (ENV["ROUNDS"]? || 5).to_i
ONLY       = ENV["ONLY"]?

# Objects with much of something.
def object(kind : String) : Tremula::Value
  value = Hash(String, Tremula::Value).new
  case kind
  when "small"   then value["x"] = 1_i64
  when "numbers" then 20_000.times { |i| value["n#{i}"] = i.to_i64 }
  when "deep"    then 5_000.times { |i| value["n#{i}"] = SlotCopy.map(sku: "sku-#{i}", count: 3_i64, price: 10_i64) }
  when "times"   then 20_000.times { |i| value["n#{i}"] = Time.unix(i) }
  when "text"    then value["text"] = "x" * 1_000_000
  when "texts"   then 2_000.times { |i| value["t#{i}"] = "x" * 500 }
  when "list"    then value["list"] = Array(Tremula::Value).new(20_000, &.to_i64)
  when "set"     then value["set"] = Set(Tremula::Value).new.concat((0...20_000).map(&.to_i64.as(Tremula::Value)))
  end
  value
end

def report(name : String, & : -> Tremula::Commands::Response) : Nil
  return unless ONLY.nil? || name.includes?(ONLY.not_nil!)
  times = Array(Time::Span).new
  answer : Tremula::Commands::Response = nil
  ROUNDS.times { times << Time.measure { answer = yield } }
  text = answer.as?(Tremula::ClientError).try(&.message) || "ended"
  puts "%-32s %7.1f ms   %s" % {name, times.min.total_milliseconds, text.includes?("nstruction") || text.includes?("gas") ? "" : text[0, 100]}
end

Log.setup(:none)

KINDS   = %w[small numbers deep times text texts list set]
READING = %w[get exists children kind size ttl details before.get before.exists]

SMALL = %w[set before.accepted random-id now identity token-name clock date print file random spin]

gate = Objects::Classes.new
gate.add(Objects::ObjectClass.new(Objects::Pattern.new("o.*"), GATEKEEPER, Objects::Limits.new, "gate", "hog".to_slice))
KINDS.each do |kind|
  copy = SlotCopy.new(gate).lead
  copy.write("set", "o.x", object(kind))
  READING.each do |function|
    report("#{function} (#{kind})") { copy.try("set", "o.x.trigger", function) }
  end
  report("get of a part (#{kind})") { copy.try("set", "o.x.trigger", "get #{kind}") }
  next unless kind == "small"
  SMALL.each { |function| report(function) { copy.try("set", "o.x.trigger", function) } }
  report("exists (long path)") { copy.try("set", "o.x.trigger", "exists #{"a" * 100_000}") }
  report("exists (deep path)") { copy.try("set", "o.x.trigger", "exists #{Array.new(100, "a").join('.')}") }
end

# What was before a change that consists of a lot.
copy = SlotCopy.new(gate).lead
many = Array(Tremula::Value).new
2_000.times { |i| many << ["set", "o.x.n#{i}", 1_i64] of Tremula::Value }
members = Array(Tremula::Value).new(5_000, &.to_i64)
%w[before.exists before.get].each do |function|
  trigger = ["set", "o.x.trigger", function] of Tremula::Value
  report("#{function} (batch)") { copy.try("batch", nil, many + [trigger.as(Tremula::Value)]) }
  report("#{function} (members)") { copy.try("batch", nil, [["set.add", "o.x.set", members] of Tremula::Value, trigger] of Tremula::Value) }
end

probe = Objects::Classes.new
probe.add(Objects::ObjectClass.new(Objects::Pattern.new("o.*"), PROBE, Objects::Limits.new, "probe"))
KINDS.each do |kind|
  value = object(kind)
  copy = SlotCopy.new(probe).lead
  copy.write("set", "o.x.other", value)
  report("set (#{kind})") { copy.try("call", "o.x.hog", SlotCopy.map(what: "set", path: "v", value: value)) }
  next unless kind == "small"
  report("set (number)") { copy.try("call", "o.x.hog", SlotCopy.map(what: "set", path: "v", value: 1_i64)) }
  report("add") { copy.try("call", "o.x.hog", SlotCopy.map(what: "add", path: "n")) }
  report("expire") { copy.try("call", "o.x.hog", SlotCopy.map(what: "expire", path: "other")) }
  report("delete") { copy.try("call", "o.x.hog", SlotCopy.map(what: "delete", path: "none")) }
end
