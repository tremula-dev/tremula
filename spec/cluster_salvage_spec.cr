require "file_utils"
require "spec"
require "../src/tremula-server"

private alias Request = Tremula::Wire::Request
private alias Entry = Tremula::Cluster::Entry
private alias WriteId = Tremula::Cluster::WriteId
private alias Lineage = Tremula::Cluster::Lineage
private alias NumberSet = Tremula::Cluster::WriteHistory::NumberSet

private def array(*items) : Tremula::Value
  items.to_a.map(&.as(Tremula::Value)).as(Tremula::Value)
end

private def map(**pairs) : Hash(String, Tremula::Value)
  result = Hash(String, Tremula::Value).new
  pairs.each { |key, value| result[key.to_s] = value }
  result
end

# A copy of the only slot of an engine, without a node around it.
private class Copy
  getter slot : Tremula::Cluster::Slot
  getter engine : Tremula::Engine
  getter lost = Array(Tremula::Cluster::LostWrites).new
  property now : Time = Time.utc(2030, 1, 1)

  def initialize
    @engine = Tremula::Engine.new(shard_count: 1)
    dispatcher = Tremula::Commands::Dispatcher.new(@engine)
    @slot = Tremula::Cluster::Slot.new(@engine.shards[0], dispatcher, Tremula::Cluster::LogBudget.new, -> { true })
    @slot.on_lost = ->(writes : Tremula::Cluster::LostWrites) { @lost << writes; nil }
  end

  # Starts over as the primary, with the first `count` writes of another copy.
  def lead(term : Int64, from : Copy? = nil, count : Int64 = Int64::MAX) : self
    @slot.start_loading(term)
    @slot.finish_loading(term) do
      from.try do |copy|
        copy.slot.log.after(0_i64).not_nil!.each { |entry| @slot.repeat(entry) if entry.seq <= count }
      end
      @slot.log.last_seq
    end
    @slot.replicas(Array(String).new, Array(String).new)
    self
  end

  def write(op : String, path : String? = nil, value : Tremula::Value = nil, opts = nil, id : WriteId? = nil) : Tremula::Value
    options = opts.try { |pairs| map(**pairs) }
    @now += 1.second
    result = @slot.write(Request.new(op, path, value, options), @now, id).response
    raise result if result.is_a?(Tremula::ClientError)
    result.as(Tremula::Value)
  end

  def read(path : String) : Tremula::Value
    @engine.get(path, @now)
  end

  # Everything that this copy has written.
  def entries : Array(Entry)
    @slot.log.after(0_i64).not_nil!
  end
end

# Two primaries that both went on from the same writes, without knowing of each other.
private def fork(& : Copy ->) : {Copy, Copy}
  old = Copy.new.lead(1_i64)
  yield old
  {old, Copy.new.lead(2_i64, old)}
end

private def salvage(into : Copy, from : Copy) : {Int32, Int32}
  result = into.slot.salvage(from.entries, into.now)
  {result.applied, result.conflicts}
end

describe "Repeating the log" do
  it "goes on after writes that have failed" do
    primary = Copy.new.lead(1_i64)
    primary.write("set", "a.text", "x")
    primary.write("expire", "a", nil, {idle_ttl_ms: 5_000_i64})
    # Reaching the text restarts the idle expiry of what it is in, which copies have to know.
    expect_raises(Tremula::WrongTypeError) { primary.write("incr", "a.text") }
    expect_raises(Tremula::WrongTypeError) { primary.write("set", "a.text.deeper", 1_i64) }
    expect_raises(Tremula::WrongTypeError) { primary.write("stream.add", "a.text", 1_i64) }
    primary.write("set", "b", 1_i64)

    copy = Copy.new
    primary.entries.each { |entry| copy.slot.repeat(entry) }
    copy.slot.log.last_seq.should eq primary.slot.log.last_seq
    copy.slot.shard.dump.should eq primary.slot.shard.dump
    primary.entries.size.should be > 3
  end
end

describe NumberSet do
  it "is a set, whatever the order" do
    20.times do |seed|
      rng = Random.new(seed)
      set = NumberSet.new
      expected = Set(Int64).new
      200.times do
        number = rng.rand(1_i64..300_i64)
        set.add(number)
        expected << number
        copy = NumberSet.new
        copy.load(set.to_value)
        set = copy if rng.rand(10) == 0
      end
      (0_i64..301_i64).each { |number| set.includes?(number).should eq expected.includes?(number) }
    end
  end

  it "forgets the oldest numbers rather than growing without limit" do
    set = NumberSet.new
    1000.times { |i| set.add(i.to_i64 * 2) }
    set.includes?(1998_i64).should be_true
    set.includes?(1996_i64).should be_true
    set.includes?(1997_i64).should be_false
    set.includes?(0_i64).should be_false
    set.to_value.as(Array(Tremula::Value)).size.should eq NumberSet::MAX_RANGES * 2
  end
end

describe Lineage do
  it "knows which writes a slot has" do
    lineage = Lineage.new
    lineage.include?(1_i64, 1_i64, 0_i64).should be_false
    lineage.note(1_i64, 1_i64, 0_u64)
    lineage.note(1_i64, 2_i64, 1_u64)
    lineage.note(3_i64, 11_i64, 10_u64)
    lineage.note(6_i64, 21_i64, 25_u64)

    lineage.include?(1_i64, 10_i64, 30_i64).should be_true
    lineage.include?(1_i64, 11_i64, 30_i64).should be_false
    # Nobody has gone on from this one.
    lineage.include?(2_i64, 11_i64, 30_i64).should be_false
    lineage.include?(3_i64, 10_i64, 30_i64).should be_false
    lineage.include?(3_i64, 20_i64, 30_i64).should be_true
    lineage.include?(6_i64, 30_i64, 30_i64).should be_true
    lineage.include?(6_i64, 31_i64, 30_i64).should be_false

    copy = Lineage.new
    copy.load(lineage.to_value)
    copy.to_value.should eq lineage.to_value
    copy.version_after(10_i64, 30_i64, 99_u64).should eq 10
    # An earlier one, if it isn't known exactly.
    copy.version_after(15_i64, 30_i64, 99_u64).should eq 10
    copy.version_after(20_i64, 30_i64, 99_u64).should eq 25
    copy.version_after(30_i64, 30_i64, 99_u64).should eq 99
  end

  it "admits what it can't know any more" do
    lineage = Lineage.new
    100.times { |i| lineage.note(i.to_i64 + 1, i.to_i64 * 10 + 1, i.to_u64) }
    lineage.include?(5_i64, 45_i64, 1000_i64).should be_nil
    lineage.include?(5_i64, 900_i64, 1000_i64).should be_false
    lineage.include?(90_i64, 895_i64, 1000_i64).should be_true
  end
end

describe "A write of a primary" do
  it "has to be on the disk as well, if that has to survive the machine" do
    directory = File.tempname("tremula", "journal")
    disk = Tremula::Cluster::DiskLog.new(directory, "secret", sync: true)
    begin
      disk.start("a~1")
      copy = Copy.new
      copy.slot.record_in(disk)
      primary = copy.lead(1_i64)
      primary.slot.replicas(["b"], [] of String)
      answers = Array(Int64).new
      write = ->(seq : Int64) do
        primary.write("incr", "n")
        primary.slot.when_confirmed(seq, 1_i64, false) { |confirmed| answers << seq if confirmed }
      end
      sync = -> { disk.sync { |_, number, seq| primary.slot.on_disk!(number, seq) } }

      write.call(1_i64)
      primary.slot.acknowledge("b", 1_i64, 1_i64)
      {answers.size, primary.slot.confirmed}.should eq({0, 0})
      sync.call
      {answers, primary.slot.confirmed}.should eq({[1_i64], 1})
      # Either can be first.
      write.call(2_i64)
      sync.call
      answers.size.should eq 1
      primary.slot.acknowledge("b", 1_i64, 2_i64)
      answers.should eq [1_i64, 2_i64]
      # What the disk has of another copy doesn't count.
      write.call(3_i64)
      primary.slot.acknowledge("b", 1_i64, 3_i64)
      primary.slot.on_disk!(99_i64, 3_i64)
      answers.size.should eq 2
      # Nothing waits for a disk that has failed.
      disk.@file.not_nil!.close
      sync.call
      primary.slot.disk_failed
      answers.should eq [1_i64, 2_i64, 3_i64]
    ensure
      disk.close
      FileUtils.rm_rf(directory)
    end
  end

  it "isn't confirmed because of a replica that doesn't have it yet" do
    primary = Copy.new.lead(1_i64)
    answers = Array({Int64, Bool}).new
    ask = ->(seq : Int64) { primary.slot.when_confirmed(seq, 1_i64, false) { |confirmed| answers << {seq, confirmed} } }
    # There is no replica, so only the object store can confirm this.
    primary.write("incr", "n")
    ask.call(1_i64)
    primary.slot.alone?.should be_true
    # One that is new hasn't got it at first, whatever it is needed for.
    primary.slot.replicas([] of String, ["b"], ["b"])
    primary.slot.alone?.should be_false
    primary.write("incr", "n")
    ask.call(2_i64)
    primary.slot.confirmed.should eq 0
    answers.should be_empty
    primary.slot.acknowledge("b", 1_i64, 1_i64)
    answers.should eq [{1_i64, true}]
    primary.slot.confirmed.should eq 1
    # With another one, both are needed.
    primary.slot.replicas([] of String, ["b", "c"], ["b", "c"])
    primary.slot.acknowledge("b", 1_i64, 2_i64)
    answers.size.should eq 1
    primary.slot.acknowledge("c", 1_i64, 2_i64)
    answers.should eq [{1_i64, true}, {2_i64, true}]
    # The object store is enough in any case.
    primary.write("incr", "n")
    ask.call(3_i64)
    primary.slot.replicas(["c"], [] of String)
    answers.size.should eq 2
    primary.slot.acknowledge("c", 1_i64, 3_i64)
    primary.write("incr", "n")
    ask.call(4_i64)
    primary.slot.replicas([] of String, [] of String)
    answers.size.should eq 3
    primary.slot.stored!(1_i64, 4_i64)
    answers.last.should eq({4_i64, true})
    answers.size.should eq 4
  end
end

describe "Writes that a slot went on without" do
  it "are added once, however often and by whomever they are returned" do
    old, new = fork(&.write("incr", "n", 5_i64))
    other = Copy.new.lead(1_i64)
    old.write("incr", "n", 10_i64)
    old.write("list.push", "l", array("a"))
    old.write("incr", "n", 20_i64, id: WriteId.new("s", 1_i64, 1_i64))
    new.write("incr", "n", 100_i64)
    new.write("list.push", "l", array("b"))

    # Another copy only got some of them.
    new.slot.salvage(old.entries[0, 3], new.now).applied.should eq 2
    salvage(new, old).should eq({1, 0})
    salvage(new, old).should eq({0, 0})
    new.read("n").should eq 135
    new.read("l").as(Array(Tremula::Value)).map(&.as(String)).sort!.should eq ["a", "b"]

    # The next primary knows, too.
    third = Copy.new.lead(3_i64, new)
    salvage(third, old).should eq({0, 0})
    third.read("n").should eq 135
    salvage(other, new)
    other.read("n").should eq 135
  end

  it "aren't repeated if the client has sent them again, even if that was long ago" do
    old, new = fork(&.write("set", "x", 0_i64))
    first, second = WriteId.new("s", 1_i64, 1_i64), WriteId.new("s", 2_i64, 2_i64)
    old.write("incr", "n", 1_i64, id: first)
    old.write("incr", "n", 10_i64, id: second)
    # The client never got an answer to the first one, but it did to the second.
    new.write("incr", "n", 1_i64, id: first)
    new.write("incr", "n", 100_i64, id: WriteId.new("s", 3_i64, 3_i64))
    new = Copy.new.lead(3_i64, new)
    salvage(new, old).should eq({1, 0})
    new.read("n").should eq 111
  end

  it "aren't repeated if nobody can know any more whether the client has done that" do
    old, new = fork(&.write("set", "x", 0_i64))
    old.write("incr", "n", 1_i64, id: WriteId.new("s", 1_i64, 1_i64))
    old.write("incr", "n", 10_i64, id: WriteId.new("s", 2_i64, 2_i64))
    old.write("set.add", "s", array("a"), id: WriteId.new("s", 3_i64, 3_i64))
    # Nobody can have repeated what has no id.
    old.write("incr", "n", 100_i64)
    result = new.slot.salvage(old.entries, new.now + 2.hours, old.entries[1].seq)
    # The first one was confirmed. Adding to a set twice does no harm.
    {result.applied, result.abandoned}.should eq({4, 1})
    new.read("n").should eq 101
    new.read("s").should eq Set{"a".as(Tremula::Value)}
    # That is settled now.
    third = Copy.new.lead(3_i64, new)
    result = third.slot.salvage(old.entries, new.now + 3.hours, old.entries.last.seq)
    {result.applied, result.conflicts, result.abandoned}.should eq({0, 0, 0})
    third.read("n").should eq 101
  end

  it "count as conflicts only once, whoever is the primary" do
    old, new = fork(&.write("set", "x", 0_i64))
    old.write("set", "x", 1_i64)
    new.write("set", "x", 2_i64)
    salvage(new, old).should eq({1, 1})
    third = Copy.new.lead(3_i64, new)
    salvage(third, old).should eq({0, 0})
    third.read("x").should eq 2
  end

  it "come before changes that replaced what they did" do
    old, new = fork do |copy|
      %w[a b c d e].each { |key| copy.write("set", key, 0_i64) }
    end
    old.write("set", "a", 1_i64)
    old.write("set", "b", 1_i64)
    old.write("set", "b", 2_i64)
    old.write("del", "c")
    old.write("del", "d")
    old.write("set", "e.x", 1_i64) rescue nil
    old.write("set", "new", 1_i64, {nx: true})
    old.write("incr", "e", 1_i64)
    new.write("set", "a", 5_i64)
    new.write("incr", "d", 5_i64)
    new.write("del", "e")

    applied, conflicts = salvage(new, old)
    applied.should eq old.entries.size - 5
    conflicts.should eq 2
    new.read("a").should eq 5
    new.read("b").should eq 2
    new.read("c").should be_nil
    new.read("d").should eq 5
    new.read("new").should eq 1
    # Nothing that adds something is dropped.
    new.read("e").should eq 1
  end

  it "keep the parts of a map that nobody else has changed" do
    old, new = fork { |copy| copy.write("set", "user", map(name: "a", age: 1_i64)) }
    old.write("merge", "user", map(name: "b", mail: "b@example.org", odd: map(deep: 1_i64)))
    old.write("merge", "user", {"not a key!" => 1_i64.as(Tremula::Value)}.as(Tremula::Value))
    new.write("set", "user.name", "c")
    salvage(new, old).should eq({2, 1})
    new.read("user.name").should eq "c"
    new.read("user.age").should eq 1
    new.read("user.mail").should eq "b@example.org"
    new.read("user.odd.deep").should eq 1
    new.read("user").as(Hash(String, Tremula::Value))["not a key!"].should eq 1
  end

  it "don't bring back what was removed in the meantime" do
    old, new = fork { |copy| copy.write("set", "user", map(name: "a")) }
    old.write("set", "user.name", "b")
    old.write("set", "other.name", "b")
    new.write("del", "user")
    salvage(new, old).should eq({2, 1})
    new.read("user").should be_nil
    new.read("other.name").should eq "b"
  end

  it "expire when they would have" do
    old, new = fork(&.write("set", "x", 0_i64))
    old.write("set", "short", 1_i64, {ttl_ms: 5_000_i64})
    old.write("set", "long", 1_i64, {ttl_ms: 60_000_i64})
    until_then = old.now + 60.seconds
    new.now = old.now + 30.seconds
    new.write("incr", "x")
    salvage(new, old).should eq({2, 0})
    new.read("short").should be_nil
    new.read("long").should eq 1
    new.now = until_then
    new.read("long").should be_nil
  end

  it "take apart batches, whose guards were met at the time" do
    old, new = fork { |copy| copy.write("set", "t.a", 1_i64) }
    batch = [Request.new("incr", "t.n", 1_i64), Request.new("set", "t.a", 2_i64), Request.new("set", "t.b", 2_i64)]
    old.write("batch", nil, batch.map(&.to_value.as(Tremula::Value)).as(Tremula::Value), {guards: [map(path: "t.a", version: 1_i64)] of Tremula::Value})
    new.write("set", "t.a", 3_i64)
    salvage(new, old).should eq({1, 1})
    new.read("t").should eq({"a" => 3_i64, "n" => 1_i64, "b" => 2_i64})
  end

  it "add members, but don't change scores that are newer" do
    old, new = fork { |copy| copy.write("set", "x", 0_i64) }
    old.write("zset.add", "z", [array("m", 1.0), array("k", 1.0)] of Tremula::Value)
    old.write("stream.add", "s", "old", {id: "5-0"})
    new.write("zset.add", "z", [array("m", 2.0)] of Tremula::Value)
    new.write("stream.add", "s", "new", {id: "9-0"})
    salvage(new, old).should eq({2, 1})
    new.write("zset.incr", "z", "m", {delta: 0.0}).should eq 2.0
    new.write("zset.incr", "z", "k", {delta: 0.0}).should eq 1.0
    new.write("stream.trim", "s", nil, {max_len: 0_i64}).should eq 2
  end

  it "are set aside whenever a copy is dropped" do
    old, _ = fork { |copy| 3.times { |i| copy.write("incr", "n", i.to_i64 + 1) } }
    old.slot.stored!(1_i64, 1_i64)
    old.slot.leave
    old.lost.map(&.entries.map(&.seq)).should eq [[2, 3]]

    # Replicas do the same, and only the object store counts for them, too.
    source = Copy.new.lead(1_i64)
    3.times { source.write("incr", "n") }
    upstream = Tremula::Cluster::Upstream.new("a")
    {true, false}.each do |journal|
      replica = Copy.new
      replica.slot.follow(1_i64)
      replica.slot.append(upstream, 1_i64, 0_i64, 0_i64, 2_i64, source.entries)[0].should eq "ok"
      replica.slot.follow(2_i64)
      replica.slot.append(upstream, 2_i64, 2_i64, 2_i64, 2_i64, Array(Entry).new)[0].should eq "mismatch"
      replica.lost.should be_empty
      if journal
        replica.slot.append(upstream, 2_i64, 2_i64, 2_i64, 2_i64, Array(Entry).new, journal: true)[0].should eq "journal"
      else
        replica.slot.install(upstream, 2_i64, 2_i64, 2_i64, 2_i64) { }
      end
      replica.lost.map(&.entries.map(&.seq)).should eq [[3]]
    end
  end

  it "are still known to a copy that was sent as a whole" do
    source = Copy.new.lead(1_i64)
    4.times { source.write("incr", "n") }
    source.slot.stored!(1_i64, 1_i64)
    tail = Tremula::Cluster::Slot::Tail.from_value(source.slot.tail.to_value)
    tail.entries.should eq source.entries[1..]
    upstream = Tremula::Cluster::Upstream.new("a")
    replica = Copy.new
    replica.slot.follow(1_i64)
    state = source.slot.dump[0]
    replica.slot.install(upstream, 1_i64, 4_i64, 1_i64, 1_i64, tail: tail) { replica.slot.load(state) { Array(String).new } }.should eq "ok"
    replica.slot.dump.should eq source.slot.dump
    replica.slot.append(upstream, 1_i64, 4_i64, 1_i64, 1_i64, Array(Entry).new)[0].should eq "ok"
    replica.slot.leave
    replica.lost.map(&.entries.map(&.seq)).should eq [[2, 3, 4]]
  end

  it "aren't confirmed by the object store if they were only stored because the node had to stop" do
    copy = Copy.new.lead(1_i64)
    copy.slot.replicas(["r"], Array(String).new)
    copy.write("incr", "n")
    confirmed = Array(Bool).new
    copy.slot.when_confirmed(1_i64, 1_i64, false) { |result| confirmed << result; nil }
    copy.slot.stored!(1_i64, 1_i64, settled: false)
    confirmed.should be_empty
    copy.slot.acknowledge("r", 1_i64, 1_i64)
    confirmed.should eq [true]
  end

  it "leave the same data on a copy that repeats them" do
    old, new = fork { |copy| copy.write("set", "m", map(a: 1_i64)) }
    old.write("incr", "m.n")
    old.write("set", "m", map(b: 1_i64, c: 2_i64))
    new.write("set", "m.b", 7_i64)
    salvage(new, old)
    replica = Copy.new.lead(9_i64, new)
    replica.slot.dump[0].should eq new.slot.dump[0]
    # Also from a dump.
    loaded = Copy.new
    loaded.slot.start_loading(9_i64)
    loaded.slot.finish_loading(9_i64) do
      loaded.slot.load(new.slot.dump[0]) { Array(String).new }
      loaded.slot.log.last_seq
    end
    loaded.slot.dump[0].should eq new.slot.dump[0]
  end
end
