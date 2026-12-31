require "spec"
require "../src/tremula/cluster/planner"

private alias Manifest = Tremula::Cluster::Manifest
private alias Planner = Tremula::Cluster::Planner

private def manifest(slots : Int32, factor : Int32, nodes : Array(String)) : Manifest
  result = Manifest.new(
    slots: Array.new(slots) { Tremula::Cluster::Assignment.new },
    replication_factor: factor, default_depth: 1, lease_ttl_ms: 1000_i64, rules: Hash(String, Int32).new
  )
  nodes.each { |id| join(result, id) }
  result
end

private def join(manifest : Manifest, id : String, leaving : Bool = false) : Nil
  manifest.nodes[id] = Tremula::Cluster::NodeInfo.new(id, id, "localhost", 1, leaving)
end

# Lets every node make its changes, in random order, until nobody has any left. All
# learners catch up immediately. Returns how many rounds it took.
private def settle(manifest : Manifest, rng : Random, apart = Set({String, String}).new, &changed : Manifest, Manifest -> Nil) : Int32
  Planner.place(manifest)
  300.times do |round|
    busy = false
    manifest.nodes.keys.shuffle!(rng).each do |me|
      before = manifest.copy
      ready = Set(Planner::Copy).new
      manifest.slots.each_with_index do |slot, id|
        slot.learners.each { |node| ready << Planner::Copy.new(id, node) unless apart.includes?({me, node}) }
      end
      busy = true if Planner.detour(manifest, me, manifest.nodes.keys.select { |id| apart.includes?({me, id}) }.to_set)
      busy = true if Planner.adjust(manifest, me, ready, Set(Planner::Copy).new, apart)
      Planner.handoffs(manifest, me, 16).each do |copy|
        slot = manifest.slots[copy.slot]
        slot.primary.should eq me
        slot.in_sync.should contain(copy.node)
        slot.promote(copy.node, keep_old: true)
        busy = true
      end
      manifest.slots.each { |slot| check(slot) }
      changed.call(before, manifest)
    end
    return round unless busy
  end
  raise "The nodes never stop moving slots"
end

private def settle(manifest : Manifest, rng : Random, apart = Set({String, String}).new) : Int32
  settle(manifest, rng, apart) { }
end

private def check(slot : Tremula::Cluster::Assignment) : Nil
  holders = [slot.primary] + slot.replicas
  holders.should eq holders.uniq
end

private def spread(manifest : Manifest, & : Tremula::Cluster::Assignment -> Array(String)) : Int32
  counts = Hash(String, Int32).new(0)
  manifest.nodes.each_key { |id| counts[id] = 0 }
  manifest.slots.each { |slot| yield(slot).each { |id| counts[id] += 1 } }
  counts.values.max - counts.values.min
end

describe Manifest do
  it "knows since when each node has had its copy" do
    first = manifest(1, 2, ["n0", "n1", "n2"])
    first.epoch = 10_i64
    change = ->(base : Manifest, block : Tremula::Cluster::Assignment -> Nil) do
      result = base.copy
      result.epoch = base.epoch + 1
      block.call(result.slots[0])
      result.note_changes(base)
      Manifest.decode(result.encode)
    end
    since = ->(manifest : Manifest) { ["n0", "n1", "n2"].map { |id| manifest.slots[0].held_since(id) } }

    second = change.call(first, ->(slot : Tremula::Cluster::Assignment) { slot.reload("n0"); slot.learners << "n1" })
    since.call(second).should eq [11, 11, 0]
    # What a node is to the slot doesn't matter.
    third = change.call(second, ->(slot : Tremula::Cluster::Assignment) { slot.learners.clear; slot.in_sync << "n1"; slot.promote("n1", keep_old: true); slot.learners << "n2" })
    since.call(third).should eq [11, 11, 12]
    fourth = change.call(third, ->(slot : Tremula::Cluster::Assignment) { slot.drop_replica("n0"); nil })
    since.call(fourth).should eq [0, 11, 12]
    fifth = change.call(fourth, ->(slot : Tremula::Cluster::Assignment) { slot.learners << "n0"; nil })
    since.call(fifth).should eq [14, 11, 12]
  end

  it "knows since when the backups are the same" do
    base = manifest(1, 2, ["n0", "n1", "n2"])
    base.epoch = 10_i64
    base.slots[0].reload("n0")
    base.slots[0].learners.concat(["n1", "n2"])
    epochs = [["n1"], ["n1"], ["n2"], ["n1"]].map do |backups|
      result = base.copy
      result.epoch = base.epoch + 1
      result.slots[0].backups.replace(backups)
      result.note_changes(base)
      base = Manifest.decode(result.encode)
      base.slots[0].backed_since
    end
    epochs.should eq [11, 11, 13, 14]
  end
end

describe Tremula::Cluster::Planner do
  {1, 2, 3}.each do |factor|
    it "spreads #{factor} copies evenly while nodes join, leave, and die" do
      8.times do |seed|
        rng = Random.new(seed)
        cluster = manifest(64, factor, ["n0"])
        settle(cluster, rng)
        next_id = 1

        12.times do
          case rng.rand(4)
          when 0, 1
            join(cluster, "n#{next_id}")
            next_id += 1
          when 2
            if cluster.nodes.size > 1
              id = cluster.nodes.keys.sample(rng)
              join(cluster, id, leaving: true)
              settle(cluster, rng)
              cluster.slots.each(&.holds?(id).should be_false)
              cluster.nodes.delete(id)
            end
          else
            if cluster.nodes.size > 1
              before = cluster.slots.map(&.dup)
              id = cluster.nodes.keys.sample(rng)
              Planner.bury(cluster, Set{id}).should be_true
              cluster.slots.each_with_index do |slot, i|
                slot.holds?(id).should be_false
                slot.term.should eq(before[i].primary == id ? before[i].term + (before[i].in_sync.empty? ? 2 : 1) : before[i].term)
                # Nothing has to be loaded if there was another copy.
                slot.from_storage?.should be_false if before[i].primary == id && !before[i].in_sync.empty?
              end
            end
          end
          settle(cluster, rng)

          copies = Math.min(factor, cluster.nodes.size)
          cluster.slots.each do |slot|
            slot.primary.should_not be_nil
            slot.learners.should be_empty
            slot.in_sync.size.should eq copies - 1
          end
          spread(cluster) { |slot| [slot.primary.not_nil!] + slot.in_sync }.should be <= 2
          spread(cluster) { |slot| [slot.primary.not_nil!] }.should be <= 4
        end
      end
    end
  end

  it "moves only what it has to when nodes join, and nothing back and forth" do
    {1, 2, 3}.each do |factor|
      cluster = manifest(256, factor, ["n0"])
      settle(cluster, Random.new(1))
      [2, 3, 4, 5].each do |size|
        rng = Random.new(size)
        join(cluster, "n#{size - 1}")
        added = handed = 0
        settle(cluster, rng) do |before, after|
          before.slots.zip(after.slots) do |old, new|
            handed += 1 if old.primary != new.primary
            added += (new.holders - old.holders).size
          end
        end
        copies = Math.min(factor, size)
        # The new node needs its share of copies and primaries.
        share = 256 * copies // size
        added.should be <= share + share // 4 + 8
        # A primary may have to hand over for a copy to move.
        handed.should be <= 256 // size * 2 + 32
        spread(cluster) { |slot| [slot.primary.not_nil!] + slot.in_sync }.should be <= 2
        spread(cluster) { |slot| [slot.primary.not_nil!] }.should be <= 4
      end
    end
  end

  it "turns replicas that fall behind into learners and back" do
    cluster = manifest(1, 2, ["a", "b"])
    settle(cluster, Random.new(1))
    slot = cluster.slots[0]
    primary = slot.primary.not_nil!
    replica = slot.in_sync.first
    copy = Set{Planner::Copy.new(0, replica)}

    Planner.adjust(cluster, primary, Set(Planner::Copy).new, copy).should be_true
    slot.in_sync.should be_empty
    slot.learners.should eq [replica]
    # Without an in-sync replica, only the object store has the data.
    lost = cluster.copy
    Planner.bury(lost, Set{primary})
    lost.slots[0].from_storage?.should be_true
    lost.slots[0].primary.should eq replica

    Planner.adjust(cluster, primary, copy, Set(Planner::Copy).new).should be_true
    slot.in_sync.should eq [replica]
  end

  it "survives being written to the object store" do
    cluster = manifest(8, 2, ["a", "b", "c"])
    settle(cluster, Random.new(3))
    cluster.rules["sessions"] = 2
    cluster.indexes << Tremula::Cluster::IndexDefinition.new("mail", "sessions", "user.email")
    Manifest.decode(cluster.encode).encode.should eq cluster.encode
  end

  describe "taking over from a silent node" do
    it "promotes in-sync replicas and gives every slot that is left alone a backup" do
      cluster = manifest(64, 2, ["n0", "n1", "n2"])
      settle(cluster, Random.new(1))
      before = cluster.slots.map(&.dup)
      Planner.suspend(cluster, Set{"n1"}, "n0").should be_true
      cluster.voters.should eq ["n0", "n2"]
      cluster.slots.each_with_index do |slot, id|
        check(slot)
        if before[id].holds?("n1")
          slot.primary.should eq([before[id].primary, before[id].in_sync.first].find { |node| node != "n1" })
          slot.from_storage?.should eq before[id].from_storage? if before[id].primary != "n1"
          slot.in_sync.should be_empty
          slot.backups.size.should eq 1
          slot.learners.should contain(slot.backups.first)
          # It can catch up if it comes back.
          slot.learners.should contain("n1")
          slot.backups.should_not contain("n1")
        else
          slot.in_sync.should eq before[id].in_sync
          slot.backups.should be_empty
        end
      end
      Planner.suspend(cluster, Set{"n1"}, "n0").should be_false
    end

    it "only lets a backup replace a silent primary if it says that it can" do
      cluster = manifest(1, 2, ["n0", "n1", "n2"])
      slot = cluster.slots[0]
      slot.reload("n0")
      slot.learners << "n1"
      slot.backups << "n1"

      Planner.suspend(cluster, Set{"n0"}, "n2")
      slot.primary.should eq "n0"
      Planner.suspend(cluster, Set{"n0"}, "n1", Set{0}).should be_true
      slot.primary.should eq "n1"
      slot.from_storage?.should be_true
    end

    it "loads slots from the object store only if that has everything" do
      cluster = manifest(4, 1, ["n0", "n1"])
      Planner.place(cluster)
      mine = cluster.slots.select { |slot| slot.primary == "n0" }
      mine.size.should eq 2
      Planner.suspend(cluster, Set{"n0"}, "n1")
      mine.all? { |slot| slot.primary == "n0" }.should be_true
      # Nothing was confirmed that is only in memory, if there is no other copy.
      Planner.suspend(cluster, Set{"n0"}, "n1", idle: {"n0" => 0_i64}).should be_true
      mine.all? { |slot| slot.primary == "n1" && slot.from_storage? && slot.term > 1 }.should be_true

      cluster = manifest(1, 2, ["n0", "n1", "n2"])
      slot = cluster.slots[0]
      slot.reload("n0")
      slot.in_sync << "n1"
      both, idle = Set{"n0", "n1"}, {"n0" => 100_i64, "n1" => 100_i64}
      Planner.suspend(cluster, both, "n2", idle: idle)
      slot.primary.should eq "n0"
      # It has to stay known who has everything.
      slot.in_sync.should eq ["n1"]
      Planner.suspend(cluster, both, "n2", idle: idle, stored: Set{"n1"}).should be_false
      Planner.suspend(cluster, both, "n2", stored: Set{"n0"}).should be_true
      slot.primary.should eq "n2"
      slot.from_storage?.should be_true
    end

    it "doesn't trust the object store before a primary knew that nothing else confirms its writes" do
      before = manifest(1, 2, ["n0", "n1", "n2"])
      before.epoch = 10_i64
      before.slots[0].reload("n0")
      before.slots[0].in_sync << "n1"
      cluster = before.copy
      cluster.epoch = 11_i64
      cluster.slots[0].in_sync.clear
      cluster.note_changes(before)
      cluster.slots[0].alone_since.should eq 11
      later = cluster.copy
      later.epoch = 12_i64
      later.note_changes(cluster)
      later.slots[0].alone_since.should eq 11
      Manifest.decode(later.encode).slots[0].alone_since.should eq 11

      Planner.suspend(later, Set{"n0"}, "n2", idle: {"n0" => 10_i64})
      later.slots[0].primary.should eq "n0"
      Planner.suspend(later, Set{"n0"}, "n2", idle: {"n0" => 11_i64}).should be_true
      later.slots[0].primary.should_not eq "n0"
    end

    it "waits for a copy that is cut off if the primary is gone for good" do
      cluster = manifest(2, 2, ["n0", "n1", "n2"])
      cluster.epoch = 10_i64
      synced, backed_up = cluster.slots
      synced.reload("n0")
      synced.in_sync << "n1"
      backed_up.reload("n0")
      backed_up.learners << "n1"
      backed_up.backups << "n1"
      both, idle = Set{"n0", "n1"}, {"n0" => 100_i64, "n1" => 100_i64}
      Planner.suspend(cluster, both, "n2", idle: idle)
      cluster.nodes["n1"].since.should eq 11
      cluster.epoch = 11_i64
      Planner.suspend(cluster, both, "n2", gone: Set{"n0"}, idle: idle).should be_true
      synced.primary.should eq "n1"
      synced.from_storage?.should be_false
      backed_up.primary.should eq "n1"
      # What it has stored before that doesn't include the slots that it has got now.
      cluster.nodes["n1"].since.should eq 13

      # The same goes if the lease of the primary is over.
      cluster = manifest(1, 2, ["n0", "n1", "n2"])
      cluster.slots[0].reload("n0")
      cluster.slots[0].in_sync << "n1"
      Planner.suspend(cluster, both, "n2")
      Planner.bury(cluster, Set{"n0"})
      cluster.slots[0].primary.should eq "n1"
      cluster.nodes["n1"].since.should eq cluster.epoch + 2
      # But not if nobody is left.
      Planner.bury(cluster, Set{"n1"})
      cluster.slots[0].primary.should eq "n2"
      cluster.slots[0].from_storage?.should be_true
    end
  end

  it "doesn't declare a replica in-sync that writes didn't wait for in the meantime" do
    seen = manifest(1, 2, ["n0", "n1"])
    seen.epoch = 10_i64
    seen.slots[0].reload("n0")
    seen.slots[0].learners << "n1"
    ready = Set{Planner::Copy.new(0, "n1")}
    Planner.still_ready(ready, seen, seen.copy).should eq ready
    # It was suspended, and came back.
    draft = seen.copy
    draft.nodes["n1"] = draft.nodes["n1"].copy_with(since: 11_i64)
    Planner.still_ready(ready, seen, draft).should be_empty
    # It was dropped, and added again.
    draft = seen.copy
    draft.slots[0].held_since["n1"] = 12_i64
    Planner.still_ready(ready, seen, draft).should be_empty
    # The slot was given to another node, and back.
    draft = seen.copy
    draft.slots[0].term += 2
    Planner.still_ready(ready, seen, draft).should be_empty
  end

  describe "with nodes that can't reach each other" do
    it "replaces replicas that only their primary can't reach" do
      cluster = manifest(32, 2, ["n0", "n1", "n2"])
      settle(cluster, Random.new(1))
      before = cluster.slots.map(&.dup)
      Planner.detour(cluster, "n0", Set{"n1"}).should be_true
      cluster.voters.size.should eq 3
      cluster.slots.each_with_index do |slot, id|
        check(slot)
        slot.primary.should eq before[id].primary
        if slot.primary == "n0" && before[id].in_sync == ["n1"]
          slot.in_sync.should be_empty
          slot.backups.should eq ["n2"]
          slot.learners.should contain("n1")
        else
          slot.in_sync.should eq before[id].in_sync
        end
      end
      Planner.detour(cluster, "n0", Set{"n1"}).should be_false
    end

    it "never gives them copies of the same slot, and comes to an end" do
      20.times do |seed|
        rng = Random.new(seed)
        names = Array.new(rng.rand(3..6)) { |i| "n#{i}" }
        cluster = manifest(32, 2, names)
        settle(cluster, rng)
        a, b = names.sample(2, rng)
        apart = Set{ {a, b}, {b, a} }
        settle(cluster, rng, apart)
        cluster.slots.each do |slot|
          slot.in_sync.size.should eq 1
          slot.learners.should be_empty
          apart.should_not contain({slot.primary.not_nil!, slot.in_sync.first})
        end
      end
    end
  end
end

describe "Planning with plugins" do
  it "gives nothing to nodes that lack one, unless all do" do
    plugin = Tremula::Objects::Plugin.new("orders.*", "gate", "c" * 64, interfaces: ["change-gate"])
    builtin = Tremula::Objects::Plugin.new("orders.*", "methods-only", interfaces: ["change-gate"])
    draft = Tremula::Cluster::Manifest.new(Array.new(8) { Tremula::Cluster::Assignment.new }, 1, 1, 1000_i64, Hash(String, Int32).new, plugins: [builtin, plugin])
    {"a", "b", "c"}.each { |id| draft.nodes[id] = Tremula::Cluster::NodeInfo.new(id, id, "h", 1) }
    draft.ready["b"] = [plugin.digest]
    draft.ready["c"] = [plugin.copy_with(report: true).digest]
    copy = Tremula::Cluster::Manifest.decode(draft.encode)
    copy.encode.should eq draft.encode
    Tremula::Cluster::Planner.place(copy)
    copy.slots.map(&.primary).uniq!.should eq ["b"]
    # They get their share once they have it.
    copy.ready["a"] = [plugin.digest]
    Tremula::Cluster::Planner.handoffs(copy, "b", 8).should be_empty
    learning = copy.copy
    16.times { Tremula::Cluster::Planner.adjust(learning, "b", Set(Tremula::Cluster::Planner::Copy).new, Set(Tremula::Cluster::Planner::Copy).new) }
    learning.slots.flat_map(&.learners).uniq!.should eq ["a"]

    draft.ready.clear
    Tremula::Cluster::Planner.place(draft)
    draft.slots.map(&.primary).uniq!.size.should eq 3
    draft.plugins = [builtin]
    draft.ready?("a").should be_true
  end

  it "keeps the version of a plugin that was there before" do
    versions = (1..4).map { |i| Tremula::Objects::Plugin.new("orders.*", "gate", i.to_s * 64, interfaces: ["change-gate"]) }
    other = Tremula::Objects::Plugin.new("users.*", "gate", "a" * 64, "b" * 64)
    manifest = Tremula::Cluster::Manifest.new([Tremula::Cluster::Assignment.new], 1, 1, 1000_i64, Hash(String, Int32).new, plugins: [versions[0]])
    manifest.switch([versions[1], other])
    manifest.former.should eq [versions[0]]
    manifest.switch([versions[2], other])
    manifest.former.should eq [versions[1]]
    manifest.switch([other, versions[2]])
    manifest.former.should eq [versions[1]]
    manifest.pending = Tremula::Cluster::PluginSwitch.new("x", "n", [versions[3]], {"n" => "no"})
    manifest.cleanup = Tremula::Cluster::PluginCleanup.new("n", ["c" * 64])
    manifest.blobs.should eq Set{"2" * 64, "3" * 64, "4" * 64, "a" * 64, "b" * 64}
    {"2", "c"}.each { |hash| manifest.uploads[hash * 64] = "#{hash * 64}-1" }
    copy = Tremula::Cluster::Manifest.decode(manifest.encode)
    {copy.pending, copy.cleanup, copy.former, copy.uploads}.should eq({manifest.pending, manifest.cleanup, manifest.former, manifest.uploads})
    # Only as long as there is a plugin that needs it.
    manifest.note_changes(copy)
    manifest.uploads.keys.should eq ["2" * 64]
    manifest.switch([other])
    manifest.former.should be_empty
  end
end
