require "spec"
require "../src/tremula-server"

private alias SlotStore = Tremula::Storage::SlotStore
private alias Entry = Tremula::Cluster::Entry

# Lets something happen before a list is returned.
private class MeddlingStore < ObjectStore::MemoryObjectStore
  property on_list : Proc(String, Nil)?

  def list(prefix : String? = nil) : Array(String)
    @on_list.try(&.call(prefix || ""))
    super
  end

  property on_get : Proc(String, Nil)?

  def get_if_exists(key : String) : Bytes?
    @on_get.try(&.call(key))
    super
  end
end

private def storage : Tremula::Storage::ObjectStorage
  Tremula::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
end

private def entries(term : Int64, seqs : Range(Int32, Int32)) : Array(Entry)
  seqs.map { |seq| Entry.new(seq.to_i64, term, Time.utc(2026, 1, 1), "#{term}/#{seq}".to_slice) }
end

private def section(slot : Int32, term : Int64, base : Int64, entries : Array(Entry), first : Int64 = entries.first.seq) : SlotStore::Section
  SlotStore::Section.new(slot, term, base, first, entries)
end

private def recovered(store : SlotStore, slot : Int32) : {Tremula::Value, Int64, Array(String)}
  result = store.recover(Set{slot})[slot]
  {result.state, result.seq, result.entries.map { |entry| String.new(entry.payload) }}
end

describe Tremula::Storage::SlotStore do
  it "finds nothing in an empty store" do
    recovered(SlotStore.new(storage), 3).should eq({nil, 0_i64, [] of String})
  end

  it "continues a snapshot with the later writes" do
    store = SlotStore.new(storage)
    store.write_segment("a", 1_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 1..3)), section(2, 1_i64, 0_i64, entries(1_i64, 1..1))])
    store.write_segment("a", 2_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 4..5))])
    store.write_snapshot(1, 1_i64, 3_i64, 0_i64, 1_i64, "state at 3")
    recovered(store, 1).should eq({"state at 3", 3_i64, ["1/4", "1/5"]})
    recovered(store, 2).should eq({nil, 0_i64, ["1/1"]})
  end

  it "ignores what a former primary wrote after it was replaced" do
    store = SlotStore.new(storage)
    store.write_segment("a", 1_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 1..4))])
    # The next primary only had the first two entries.
    store.write_segment("b", 1_i64, [section(1, 2_i64, 2_i64, entries(2_i64, 3..3))])
    # These arrive late.
    store.write_segment("a", 2_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 5..6))])
    store.write_snapshot(1, 1_i64, 6_i64, 0_i64, 1_i64, "wrong")
    recovered(store, 1).should eq({nil, 0_i64, ["1/1", "1/2", "2/3"]})
  end

  it "respects a term that has not written anything" do
    store = SlotStore.new(storage)
    store.write_segment("a", 1_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 1..4))])
    store.write_segment("b", 1_i64, [section(1, 2_i64, 2_i64, [] of Entry, 3_i64)])
    recovered(store, 1)[2].should eq ["1/1", "1/2"]
  end

  it "keeps what a later primary went on with, although one in between lacked it" do
    store = SlotStore.new(storage)
    store.write_segment("a", 1_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 1..2))])
    # The second primary didn't get everything, and nothing that it wrote was confirmed.
    store.write_segment("b", 1_i64, [section(1, 2_i64, 3_i64, entries(1_i64, 3..3) + entries(2_i64, 4..5))])
    recovered(store, 1)[2].should eq ["1/1", "1/2", "1/3", "2/4", "2/5"]
    # The third one was a replica of the first.
    store.write_segment("c", 1_i64, [section(1, 3_i64, 6_i64, entries(1_i64, 3..4))])
    recovered(store, 1)[2].should eq ["1/1", "1/2", "1/3", "1/4"]
    store.write_segment("c", 2_i64, [section(1, 3_i64, 6_i64, entries(1_i64, 5..6) + entries(3_i64, 7..7))])
    recovered(store, 1)[2].should eq ["1/1", "1/2", "1/3", "1/4", "1/5", "1/6", "3/7"]
  end

  it "stops at a gap" do
    store = SlotStore.new(storage)
    store.write_segment("a", 1_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 1..2))])
    store.write_segment("a", 2_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 4..5))])
    recovered(store, 1)[2].should eq ["1/1", "1/2"]
  end

  it "only deletes what a snapshot of the current term replaces" do
    objects = storage
    store = SlotStore.new(objects)
    store.write_segment("a", 1_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 1..3)), section(2, 1_i64, 0_i64, entries(1_i64, 1..1))])
    store.write_segment("a", 2_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 4..5))])
    store.write_snapshot(1, 1_i64, 2_i64, 0_i64, 1_i64, "old")
    store.write_snapshot(1, 1_i64, 5_i64, 0_i64, 1_i64, "new")

    # Slot 1 has another primary already, which may not have seen the snapshots.
    store.collect_garbage([] of String) { [1_i64, 2_i64, 1_i64] }.should eq 0
    # The first segment is still needed for slot 2.
    store.collect_garbage([] of String) { [1_i64, 1_i64, 1_i64] }.should eq 2
    recovered(store, 1).should eq({"new", 5_i64, [] of String})
    recovered(store, 2).should eq({nil, 0_i64, ["1/1"]})
    store.write_snapshot(2, 1_i64, 1_i64, 0_i64, 1_i64, "two")
    store.collect_garbage([] of String) { [1_i64, 1_i64, 1_i64] }.should eq 1
    objects.list("log/").should be_empty
    recovered(store, 2).should eq({"two", 1_i64, [] of String})
  end

  it "packs segments, but not what others need to fence off a node" do
    objects = storage
    store = SlotStore.new(objects)
    100.times { |i| store.write_segment("a", i.to_i64 + 1, [section(1, 1_i64, 0_i64, entries(1_i64, i + 1..i + 1))]) }
    store.write_segment("b", 1_i64, [section(2, 1_i64, 0_i64, entries(1_i64, 1..1))])
    before = recovered(store, 1)
    store.pack("a", 0_i64).should eq 99
    objects.list("log/").should eq ["log/a/000000000100", "log/b/000000000001"]
    objects.list("pack/").should eq ["pack/a/000000000001-000000000099"]
    recovered(store, 1).should eq before
    before[2].size.should eq 100

    # There is nothing left to do.
    store.pack("a", 99_i64).should eq 99
    store.pack("b", 0_i64).should eq 0
    store.pack("c", 0_i64).should eq 0
    store.fence("a")
    store.write_segment("a", 101_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 101..101))]).should be_false

    # A snapshot replaces a pack, too.
    store.write_snapshot(1, 1_i64, 99_i64, 0_i64, 1_i64, "all")
    store.collect_garbage(["a", "b"]) { [1_i64, 1_i64, 1_i64] }.should eq 1
    objects.list("pack/").should be_empty
    recovered(store, 1).should eq({"all", 99_i64, ["1/100"]})
  end

  it "recovers while others pack what it is reading" do
    memory = MeddlingStore.new
    store = SlotStore.new(Tremula::Storage::ObjectStorage.new(memory))
    100.times { |i| store.write_segment("n#{i % 5}", i // 5 + 1_i64, [section(i % 5, 1_i64, 0_i64, entries(1_i64, i // 5 + 1..i // 5 + 1))]) }
    # Something has gone whenever this has just listed it.
    nodes = (0...5).to_a
    memory.on_list = ->(prefix : String) do
      nodes.shift?.try { |node| store.pack("n#{node}", 0_i64) } if prefix == "snap/"
      nil
    end
    recovered = store.recover((0...5).to_set)
    # What had been read before didn't have to be found again.
    nodes.should eq [2, 3, 4]
    recovered.values.map(&.entries.size).should eq [20] * 5
  end

  it "gives each slot away as soon as it is there, and only once" do
    memory = MeddlingStore.new
    store = SlotStore.new(Tremula::Storage::ObjectStorage.new(memory))
    20.times do |slot|
      store.write_segment("n", slot + 1_i64, [section(slot, 1_i64, 0_i64, entries(1_i64, 1..2))])
      store.write_snapshot(slot, 1_i64, 1_i64, 0_i64, 1_i64, "state")
    end
    # The snapshot of one slot is replaced while the others are being read.
    replace = true
    memory.on_get = ->(name : String) do
      if replace && name.starts_with?("snap/000007")
        replace = false
        store.write_snapshot(7, 1_i64, 2_i64, 0_i64, 1_i64, "later")
        memory.delete(name)
      end
      nil
    end
    given = Hash(Int32, Tremula::Storage::SlotStore::Recovered).new
    busy = false
    store.recover((0...20).to_set) do |slot, recovered|
      busy.should be_false
      busy = true
      Fiber.yield
      given.has_key?(slot).should be_false
      given[slot] = recovered
      busy = false
    end
    given.keys.sort!.should eq (0...20).to_a
    given.delete(7).try(&.state).should eq "later"
    given.values.map(&.state).uniq!.should eq ["state"]
    given.values.map(&.entries.size).uniq!.should eq [1]
  end

  it "fences off a node, whose next segment fails" do
    storage = Tremula::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
    store = Tremula::Storage::SlotStore.new(storage)
    store.write_segment("a", 1_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 1..2))]).should be_true
    store.fence("a")
    store.write_segment("a", 2_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 3..3))]).should be_false
    store.write_segment("a", 2_i64, [] of Tremula::Storage::SlotStore::Section).should be_false
    store.recover(Set{1})[1].entries.size.should eq 2
    # Its own segments aren't mistaken for that when a reply was lost.
    store.write_segment("a", 1_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 1..2))]).should be_true
    # After it has found out why, it can go on.
    store.last_segment("a").should eq 2
    store.write_segment("a", 3_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 3..3))]).should be_true
    store.recover(Set{1})[1].entries.size.should eq 3

    # A node that has written nothing yet can be fenced off, too.
    store.fence("b")
    store.write_segment("b", 1_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 4..4))]).should be_false
    # The numbers of nodes that are still there aren't forgotten.
    store.collect_garbage(["a", "b"]) { [1_i64, 1_i64] }
    store.last_segment("b").should eq 1
  end

  it "keeps what a node said when it stopped, however often it is fenced off" do
    store = Tremula::Storage::SlotStore.new(Tremula::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new))
    store.withdrawal("a").should be_nil
    store.write_withdrawal("a", 1_i64, "stopped").should be_true
    3.times { store.fence("a") }
    store.withdrawal("a").should eq "stopped"
    # It doesn't count any more once the node has gone on.
    store.write_segment("a", 5_i64, [section(1, 1_i64, 0_i64, entries(1_i64, 1..1))]).should be_true
    store.fence("a")
    store.withdrawal("a").should be_nil
  end

  it "treats a damaged last segment as no withdrawal known" do
    raw = ObjectStore::MemoryObjectStore.new
    objects = Tremula::Storage::ObjectStorage.new(raw)
    store = SlotStore.new(objects)
    store.write_withdrawal("a", 1_i64, "stopped").should be_true
    name = raw.list("log/a/").first
    bytes = raw.get(name).dup
    bytes[-1] ^= 0xff_u8
    raw.put(name, bytes)
    store.withdrawal("a").should be_nil
  end

  it "recovers a correct history whatever is lost, late, or collected" do
    1000.times do |seed|
      rng = Random.new(seed)
      objects = storage
      store = SlotStore.new(objects)
      # The history that the current primary has, as {seq => term}.
      history = [0_i64]
      stored = 0
      term = 1_i64
      base = 0_i64
      late = Array(SlotStore::Section).new
      segment = 0_i64
      # Whether there may be more in the store than the current primary has put there.
      extra = false

      60.times do
        case rng.rand(12)
        when 0..4
          rng.rand(1..3).times { history << term }
        when 5, 6
          next if stored == history.size - 1
          list = (stored + 1...history.size).map { |seq| Entry.new(seq.to_i64, history[seq], Time.utc(2026, 1, 1), "#{history[seq]}/#{seq}".to_slice) }
          segment += 1
          store.write_segment("n", segment, [section(0, term, base, list)])
          stored = history.size - 1
          extra = false
        when 7
          state = history.join(',')
          store.write_snapshot(0, term, history.size.to_i64 - 1, base, history.last, state)
          stored = history.size - 1
          extra = false
        when 8
          store.collect_garbage([] of String) { [term] }
        when 11
          store.pack("n", 0_i64)
        when 9
          # A replica that lacks some writes becomes the primary, and fails before any of its own
          # are confirmed. Another one that has everything goes on.
          term += 1
          short = history[0..rng.rand(stored..history.size - 1)]
          short_base = short.size.to_i64 - 1
          rng.rand(3).times { short << term }
          list = (stored + 1...short.size).map { |seq| Entry.new(seq.to_i64, short[seq], Time.utc(2026, 1, 1), "#{short[seq]}/#{seq}".to_slice) }
          segment += 1
          store.write_segment("n", segment, [section(0, term, short_base, list, stored + 1_i64)])
          term += 1
          base = history.size.to_i64 - 1
          segment += 1
          store.write_segment("n", segment, [section(0, term, base, [] of Entry, stored + 1_i64)])
          extra = true
        else
          # A new primary loads the slot, while the old one goes on for a while.
          old = history.dup
          rng.rand(3).times { old << term }
          if old.size - 1 > stored
            list = (stored + 1...old.size).map { |seq| Entry.new(seq.to_i64, old[seq], Time.utc(2026, 1, 1), "#{old[seq]}/#{seq}".to_slice) }
            late << section(0, term, base, list)
          end
          term += 1
          result = store.recover(Set{0})[0]
          certain = history[0..stored]
          history = result.state.as(String?).try(&.split(',').map(&.to_i64)) || [0_i64]
          result.entries.each { |entry| history << entry.term }
          history[0..stored].should eq certain
          base = history.size.to_i64 - 1
          stored = result.certain.to_i
          segment += 1
          store.write_segment("n", segment, [section(0, term, base, [] of Entry, stored + 1_i64)])
          late.each do |section|
            segment += 1
            store.write_segment("n", segment, [section])
          end
          late.clear
          extra = stored < base
        end
      end

      result = store.recover(Set{0})[0]
      found = result.state.as(String?).try(&.split(',').map(&.to_i64)) || [0_i64]
      result.entries.each { |entry| found << entry.term }
      found = found[0..stored] if extra
      found.should eq history[0..stored]
    end
  end
end

describe Tremula::Cluster::SlotLog do
  it "knows its entries until they are trimmed" do
    budget = Tremula::Cluster::LogBudget.new
    log = Tremula::Cluster::SlotLog.new(budget)
    5.times { |i| log.append(i < 3 ? 1_i64 : 2_i64, Time.utc, Bytes.new(100)) }
    log.term_at(0_i64).should eq 0
    log.term_at(3_i64).should eq 1
    log.term_at(4_i64).should eq 2
    log.term_at(6_i64).should be_nil
    log.after(2_i64).not_nil!.map(&.seq).should eq [3, 4, 5]
    log.after(2_i64, 4_i64).not_nil!.map(&.seq).should eq [3, 4]
    log.after(0_i64, max_bytes: 200_i64).not_nil!.map(&.seq).should eq [1, 2]
    log.after(5_i64).not_nil!.should be_empty
    log.after(6_i64).should be_nil

    log.trim(3_i64)
    log.after(2_i64).should be_nil
    log.term_at(3_i64).should eq 1
    log.after(3_i64).not_nil!.map(&.seq).should eq [4, 5]
    budget.used.should eq log.bytes
    log.trim(5_i64, keep_bytes: 200_i64)
    log.start_seq.should eq 4
    log.reset(9_i64, 3_i64)
    log.append(3_i64, Time.utc, Bytes.empty).seq.should eq 10
    budget.used.should eq Entry::OVERHEAD
  end

  it "keeps the right entries when there are very many" do
    budget = Tremula::Cluster::LogBudget.new
    log = Tremula::Cluster::SlotLog.new(budget)
    seqs = ->(after : Int64) { log.after(after).not_nil!.map(&.seq) }
    3000.times { |i| log.append((i // 1000 + 1).to_i64, Time.utc, i.to_s.to_slice) }
    {511, 512, 513, 1024, 1500, 2999}.each do |seq|
      log.trim(seq.to_i64)
      log.start_seq.should eq seq
      log.term_at(seq.to_i64 + 1).should eq seq // 1000 + 1
      seqs.call(seq.to_i64).should eq (seq + 1..3000).to_a
      String.new(log.after(seq.to_i64).not_nil!.first.payload).should eq seq.to_s
    end
    log.trim(3000_i64)
    seqs.call(3000_i64).should be_empty
    600.times { log.append(4_i64, Time.utc, Bytes.empty) }
    seqs.call(3000_i64).should eq (3001..3600).to_a
    budget.used.should eq 600 * Entry::OVERHEAD
  end

  it "gives back the memory of what is trimmed" do
    used = -> { 3.times { GC.collect }; GC.stats.heap_size.to_i64 - GC.stats.free_bytes.to_i64 }
    log = Tremula::Cluster::SlotLog.new
    before = used.call
    200_000.times { log.append(1_i64, Time.utc, Bytes.empty) }
    (used.call - before).should be > 15_000_000
    log.trim(199_990_i64)
    (used.call - before).should be < 5_000_000
    log.after(199_990_i64).not_nil!.size.should eq 10
  end
end
