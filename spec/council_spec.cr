require "spec"
require "../src/tremula-server"

private alias Ballot = Tremula::Cluster::Ballot
private alias Vote = Tremula::Cluster::Vote
private alias Manifest = Tremula::Cluster::Manifest

private def proposal(author : String, epoch : Int64 = 2_i64) : Manifest
  Manifest.new(
    slots: [Tremula::Cluster::Assignment.new], replication_factor: 2, default_depth: 1, lease_ttl_ms: 1000_i64,
    rules: Hash(String, Int32).new, secret: "s", epoch: epoch, author: author
  )
end

describe Tremula::Cluster::Vote do
  it "keeps its promises" do
    vote = Vote.new
    vote.turn_to(2_i64)
    vote.prepare(Ballot.new(5_i64, "a")).should be_true
    vote.prepare(Ballot.new(4_i64, "b")).should be_false
    vote.accept(Ballot.new(4_i64, "b"), proposal("b")).should be_false
    vote.accept(Ballot.new(5_i64, "a"), proposal("a")).should be_true
    vote.accepted.not_nil!.manifest.author.should eq "a"
    vote.prepare(Ballot.new(5_i64, "b")).should be_true
    vote.accepted.not_nil!.manifest.author.should eq "a"

    vote.shun(["x"])
    vote.turn_to(2_i64)
    vote.shunned.should eq Set{"x"}
    vote.turn_to(3_i64)
    vote.accepted.should be_nil
    vote.shunned.should be_empty
  end

  it "accepts nothing once the object store decides" do
    vote = Vote.new
    vote.turn_to(2_i64)
    vote.prepare(Ballot.new(1_i64, "a"), seal: true).should be_true
    vote.accept(Ballot.new(2_i64, "a"), proposal("a")).should be_false
  end

  it "never lets two majorities agree on different things, whatever is lost or late" do
    decided_runs = 0
    500.times do |seed|
      rng = Random.new(seed)
      size = {3, 4, 5}.sample(rng)
      needed = size // 2 + 1
      votes = Array.new(size) { Vote.new.tap(&.turn_to(2_i64)) }
      # Each step is one message, and those of different proposers mix in any order.
      proposers = Array.new(3) { |i| {name: "p#{i}", round: 0_i64, promises: Hash(Int32, Vote::Accepted?).new, value: nil.as(Manifest?)} }
      accepted_by = Hash({Ballot, String}, Set(Int32)).new { |hash, key| hash[key] = Set(Int32).new }

      400.times do
        index = rng.rand(3)
        proposer = proposers[index]
        ballot = Ballot.new(proposer[:round], proposer[:name])
        to = rng.rand(size)
        lost = rng.rand(4) == 0
        case rng.rand(20)
        when 0
          # Gives up and starts again.
          round = proposers.max_of(&.[:round]) + 1
          proposers[index] = {name: proposer[:name], round: round, promises: Hash(Int32, Vote::Accepted?).new, value: nil.as(Manifest?)}
        when 1..9
          next if proposer[:round] == 0 || proposer[:value]
          next unless votes[to].prepare(ballot)
          next if lost
          proposer[:promises][to] = votes[to].accepted
          if proposer[:promises].size == needed
            earlier = proposer[:promises].values.compact.max_by?(&.ballot).try(&.manifest)
            value = earlier || proposal("#{proposer[:name]}-#{proposer[:round]}")
            proposers[index] = {name: proposer[:name], round: proposer[:round], promises: proposer[:promises], value: value}
          end
        else
          value = proposer[:value] || next
          accepted_by[{ballot, value.author}] << to if votes[to].accept(ballot, value)
        end
      end

      decided = accepted_by.select { |_, voters| voters.size >= needed }.map { |key, _| key[1] }.uniq!
      decided.size.should be <= 1
      decided_runs += 1 unless decided.empty?
    end
    decided_runs.should be > 300
  end

  it "never lets a majority decide after the object store may" do
    overruled = 0
    1000.times do |seed|
      rng = Random.new(seed)
      size = {3, 4, 5, 7}.sample(rng)
      needed = size // 2 + 1
      votes = Array.new(size) { Vote.new.tap(&.turn_to(2_i64)) }
      # One proposer tries to get a majority, while others stop or are asked to leave the
      # decision to the object store, in any order.
      ballot = Ballot.new(1_i64, "p")
      promised = (0...size).to_a.shuffle(rng).select { |i| votes[i].prepare(ballot) if rng.rand(5) > 0 }
      asking = promised.size >= needed ? promised.shuffle(rng) : Array(Int32).new
      sealing = (0...size).to_a.shuffle(rng)
      accepted, sealed = Set(Int32).new, Set(Int32).new
      found = Array(Vote::Accepted).new
      until (asking.empty? && sealing.empty?) || sealed.size > size - needed
        if rng.next_bool
          to = asking.pop? || next
          accepted << to if votes[to].accept(ballot, proposal("p"))
        else
          to = sealing.pop? || next
          if rng.next_bool
            votes[to].withdraw
          elsif !votes[to].prepare(Ballot.new(2_i64, "q"), seal: true)
            next
          end
          sealed << to
          votes[to].accepted.try { |value| found << value }
        end
      end
      next if sealed.size <= size - needed
      accepted.concat(asking.select { |id| votes[id].accept(ballot, proposal("p")) })
      # Whatever has been decided, or still is, has to be known by then.
      if accepted.size >= needed
        overruled += 1
        found.map(&.manifest.author).should contain("p")
      end
    end
    overruled.should be > 20
  end
end

describe Tremula::Cluster::Council do
  it "knows who loses something by a change without having asked for it" do
    current = proposal("x", 1_i64)
    {"a", "b"}.each { |id| current.nodes[id] = Tremula::Cluster::NodeInfo.new(id, id, "localhost", 1) }
    current.slots[0].reload("a")

    draft = current.copy
    draft.slots[0].reload("b")
    Tremula::Cluster::Council.replaced(current, draft).should eq Set{"a"}
    draft.proposer = "a"
    Tremula::Cluster::Council.replaced(current, draft).should be_empty

    draft = current.copy
    draft.nodes["b"] = draft.nodes["b"].copy_with(suspended: true)
    Tremula::Cluster::Council.replaced(current, draft).should eq Set{"b"}
  end
end

describe Tremula::Cluster::Manifest do
  it "keeps everything when it is stored" do
    manifest = proposal("x")
    manifest.nodes["a"] = Tremula::Cluster::NodeInfo.new("a", "a", "localhost", 1, suspended: true)
    manifest.slots[0].reload("a")
    manifest.slots[0].learners << "b"
    manifest.slots[0].backups << "b"
    manifest.proposer = "a"
    decoded = Manifest.decode(manifest.encode)
    decoded.encode.should eq manifest.encode
    decoded.nodes["a"].suspended.should be_true
    decoded.slots[0].backups.should eq ["b"]
    decoded.proposer.should eq "a"
    decoded.voters.should be_empty
  end
end

describe Tremula::Cluster::Council::Contact do
  # How long a node counts as silent that was last heard `before` ms before this one was held up
  # `times` times in a row, each time for `gap` ms.
  silence = ->(before : Int64, gap : Int64, times : Int32) do
    contact = Tremula::Cluster::Council::Contact.new(0_i64)
    now = before
    times.times do
      now += gap
      contact.excuse(now, gap, tolerance: 20_i64, timeout: 60_i64)
    end
    contact.silence(now)
  end

  it "doesn't blame others for a pause of this node" do
    silence.call(10_i64, 5000_i64, 1).should eq 0
    silence.call(10_i64, 50_i64, 1).should eq 0
    silence.call(10_i64, 30_i64, 5).should eq 0
  end

  it "notices failures even if this node is held up all the time" do
    silence.call(0_i64, 25_i64, 60).should be >= 900
    silence.call(0_i64, 100_i64, 60).should be >= 900
  end

  it "doesn't take a silent node for one that responds" do
    silence.call(200_i64, 5000_i64, 1).should eq 220
  end

  it "starts over when the node is heard again" do
    contact = Tremula::Cluster::Council::Contact.new(0_i64)
    contact.excuse(5000_i64, 4000_i64, tolerance: 20_i64, timeout: 60_i64)
    contact.silence(5000_i64).should eq 1020
    contact.renew(5001_i64)
    contact.silence(5011_i64).should eq 10
    contact.excuse(5050_i64, 39_i64, tolerance: 20_i64, timeout: 60_i64)
    contact.silence(5050_i64).should eq 0
  end
end

describe Tremula::Cluster::Council::Report do
  it "doesn't take the silence of the reporter for that of the node it was about" do
    report = Tremula::Cluster::Council::Report.new(20_i64, 1_000_i64)
    report.silent?(1_020_i64, 100_i64, 33_i64).should be_false
    # Nothing new has arrived since then, or this node was held up.
    report.silent?(1_500_i64, 100_i64, 33_i64).should be_false
    # It isn't certain either that the node is still heard.
    report.recent?(1_079_i64, 100_i64).should be_true
    report.recent?(1_080_i64, 100_i64).should be_false
  end

  it "counts the time until the next report" do
    report = Tremula::Cluster::Council::Report.new(80_i64, 1_000_i64)
    report.silent?(1_019_i64, 100_i64, 33_i64).should be_false
    report.silent?(1_020_i64, 100_i64, 33_i64).should be_true
    gone = Tremula::Cluster::Council::Report.new(nil, 1_000_i64)
    gone.silent?(1_000_i64, 100_i64, 33_i64).should be_true
    gone.recent?(1_000_i64, 100_i64).should be_false
  end
end

describe "Council silent_for_most? with quiet reporter" do
  it "does not count a stale report from a quiet reporter as silence, and never reports negative silence" do
    storage = Tremula::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
    manifest = Manifest.new(
      slots: [Tremula::Cluster::Assignment.new], replication_factor: 2, default_depth: 1, lease_ttl_ms: 10_000_i64,
      rules: Hash(String, Int32).new, secret: "s", epoch: 1_i64, author: "a", failover_ms: 120_i64
    )
    {"a", "b", "c"}.each { |id| manifest.nodes[id] = Tremula::Cluster::NodeInfo.new(id, id, "127.0.0.1", 1) }
    control = Tremula::Cluster::Control.new(storage, manifest)
    lease = Tremula::Cluster::Lease.new(storage, "a", 10_000_i64)
    peers = Tremula::Cluster::PeerPool.new("s", false)
    lane = Tremula::Cluster::Background::Lane.new("test")
    council = Tremula::Cluster::Council.new("a", control, lease, peers, lane)
    begin
      line_b = council.@lines["b"]
      line_c = council.@lines["c"]
      line_b.hear
      line_c.answer
      sleep 130.milliseconds
      now = Tremula::Cluster.clock
      line_c.answer
      # Simulate b being silent locally (> 120 ms), while c reported b was heard 10 ms ago at `now - 200` (c went quiet since).
      line_c.reports["b"] = Tremula::Cluster::Council::Report.new(10_i64, now - 200)

      # With @report_validity = failover_ms // 3 = 40 ms, 10 + min(200, 40) = 50 < 120, so c's stale report is not silent.
      council.silent_for_most?(manifest.voters, "b", now).should be_false

      # If c freshly reported b as silent 100 ms ago 25 ms ago, 100 + 25 >= 120, so majority agrees b is silent.
      line_c.reports["b"] = Tremula::Cluster::Council::Report.new(100_i64, now - 25)
      council.silent_for_most?(manifest.voters, "b", now).should be_true

      # Even if `heard` is renewed slightly ahead of clock read, silence clamps to >= 0 (never -1).
      line_c.@heard.renew(Tremula::Cluster.clock + 50)
      line_c.@answered.renew(Tremula::Cluster.clock + 50)
      line_c.silence.should eq 0_i64
    ensure
      council.close
      peers.close_all
    end
  end
end
