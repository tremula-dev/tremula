require "./cluster_helper"

# Counts through one client connection with several fibers, and notes the longest wait. Every
# write has to succeed.
private class Load
  getter longest = 0.0
  getter errors = Array(String).new
  @counts = Hash(String, Int64).new(0_i64)
  @stopped = Atomic(Bool).new(false)
  @done = Channel(Nil).new
  @mutex = Mutex.new
  @fibers : Int32

  def initialize(@fibers : Int32 = 16, &@incr : String -> TaskHive::Value)
    @fibers.times { |i| spawn { run(i) } }
  end

  private def run(number : Int32) : Nil
    i = 0
    until @stopped.get
      i += 1
      write("f#{number}-#{i % 16}")
    end
    @done.send(nil)
  end

  private def write(key : String) : Nil
    started = Time.instant
    result = @incr.call(key)
    took = (Time.instant - started).total_milliseconds
    @mutex.synchronize do
      expected = @counts[key] + 1
      @counts[key] = expected
      @longest = Math.max(@longest, took)
      @errors << "#{key} is #{result}, not #{expected}" unless result == expected
    end
  rescue ex
    @mutex.synchronize { @errors << ex.inspect }
    @stopped.set(true)
  end

  # The longest wait of a write that wasn't done before the block.
  def longest_wait(span : Time::Span, & : ->) : Float64
    @mutex.synchronize { @longest = 0.0 }
    yield
    sleep span
    @mutex.synchronize { @longest }
  end

  def stop : Nil
    @stopped.set(true)
    @fibers.times { @done.receive }
  end

  def check(client : TaskHive::Client) : Nil
    @errors.should be_empty
    @counts.should_not be_empty
    @counts.each { |key, count| client.get(key, consistency: "primary").should eq count }
  end
end

private def under_load(cluster : TestCluster, & : Load ->) : Nil
  client = cluster.client(cluster.servers[0])
  load = Load.new { |key| client.incr(key).as(TaskHive::Value) }
  sleep 200.milliseconds
  yield load
  load.stop
  load.check(client)
end

describe "Failover" do
  it "waits for one request to the object store, but not for a lease" do
    waits = Array.new(3) do
      longest = 0.0
      with_cluster(3, lease_ttl: 10.seconds) do |cluster|
        cluster.stores.each_value(&.delay = 100.milliseconds)
        under_load(cluster) do |load|
          longest = load.longest_wait(1.second) { cluster.servers[1].abort }
        end
      end
      longest
    end
    # Normally, it is less than 200. Other programs can slow it down, though not every time.
    waits.min.should be < 500
  end

  it "replaces nobody without the object store" do
    with_cluster(3, lease_ttl: 10.seconds) do |cluster|
      under_load(cluster) do |load|
        epoch = cluster.manifest.epoch
        cluster.without_store do
          cluster.servers[1].abort
          sleep 700.milliseconds
          cluster.alive.each { |server| cluster.node(server).manifest.epoch.should eq epoch }
        end
      end
      cluster.settle
      cluster.check_copies
    end
  end

  it "copes with one node failing after the other" do
    with_cluster(4, lease_ttl: 10.seconds) do |cluster|
      under_load(cluster) do |load|
        3.times do |i|
          load.longest_wait(700.milliseconds) { cluster.servers[i + 1].abort }.should be < 700
        end
        # They are still members, but have no say.
        cluster.manifest.voters.should eq [cluster.node(cluster.servers[0]).id]
      end
    end
  end

  it "has two copies again as soon as another node can take one" do
    with_cluster(3, lease_ttl: 10.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      200.times { |i| client.incr("k#{i}") }
      lost = cluster.node(cluster.servers[1]).id
      cluster.servers[1].abort
      200.times { |i| client.incr("k#{i}").should eq 2 }
      # Those that can only be in memory yet are on a backup.
      cluster.servers[2].abort if cluster.manifest.nodes[lost].suspended
      200.times { |i| client.incr("k#{i}").should eq 3 }
    end
  end

  it "keeps confirmed writes if the new primary fails before its backup has the data" do
    with_cluster(3, lease_ttl: 10.seconds) do |cluster|
      # Only what a backup has can save the writes.
      cluster.stores.each_value do |store|
        store.before_create = ->(name : String) { raise ObjectStore::Error.new("disk full") if name.starts_with?("log/") && name.includes?("n") && !name.starts_with?("log/n0") }
      end
      client = cluster.client(cluster.servers[0])
      paths = (0..).each.map { |i| "b#{i}" }.select { |path| cluster.primary(path) == cluster.servers[1] && cluster.replica(path) == cluster.servers[2] }.first(20).to_a
      paths.each { |path| client.set(path, 1_i64).should be_true }
      cluster.servers[1].abort
      paths.each { |path| client.incr(path).should eq 2 }
      # It took over, since nobody else had a copy. Once the last node has one, too, it may already be
      # the primary of some.
      cluster.servers[2].abort
      paths.each { |path| client.incr(path).should eq 3 }
    end
  end

  it "goes on after most nodes were lost at once, without waiting for their leases" do
    with_cluster(3, replication_factor: 3, lease_ttl: 6.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      50.times { |i| client.set("k#{i}", i.to_i64) }
      cluster.servers[1..].each(&.abort)
      started = Time.instant
      50.times { |i| client.incr("k#{i}").should eq i + 1 }
      # Normally, it is about 1 second.
      (Time.instant - started).should be < 6.seconds
      cluster.settle
    end
  end

  it "starts again after all nodes were lost at once" do
    with_cluster(3) do |cluster|
      client = cluster.client(cluster.servers[0])
      50.times { |i| client.set("k#{i}", i.to_i64, consistency: "durable") }
      cluster.servers.each(&.abort)
      cluster.add
      cluster.add
      cluster.settle
      client = cluster.client(cluster.alive[0])
      50.times { |i| client.get("k#{i}", consistency: "primary").should eq i }
      cluster.check_copies
    end
  end

  it "moves the slots of a node that loses the object store before its lease is over" do
    with_cluster(3, lease_ttl: 2.seconds) do |cluster|
      under_load(cluster) do |load|
        node = cluster.node(cluster.servers[1])
        # Until long after its lease has ended.
        load.longest_wait(3.seconds) { cluster.stores[cluster.servers[1]].unreachable = true }.should be < 700
        cluster.manifest.slots.none? { |slot| slot.primary == node.id }.should be_true
        cluster.stores[cluster.servers[1]].unreachable = false
      end
      cluster.settle
      cluster.check_copies
    end
  end

  it "doesn't let clients of a cluster wait for a node that fails" do
    with_cluster(3, lease_ttl: 10.seconds) do |cluster|
      smart = TaskHive::ClusterClient.new(cluster.servers.map { |server| {"127.0.0.1", server.port.not_nil!} })
      load = Load.new { |key| smart.incr(key).as(TaskHive::Value) }
      sleep 200.milliseconds
      load.longest_wait(700.milliseconds) { cluster.servers[1].abort }.should be < 700
      load.stop
      load.check(cluster.client(cluster.servers[0]))
      smart.close
    end
  end

  it "lets nobody replace a primary that may still be active" do
    with_cluster(3, lease_ttl: 10.seconds) do |cluster|
      voter, primary = cluster.node(cluster.servers[0]), cluster.node(cluster.servers[1])
      voter.manifest.failover_ms.should eq 60
      epoch = voter.manifest.epoch + 1
      round = 1_000_000_i64
      ask = ->(op : String, value : TaskHive::Value) do
        opts = options(to: voter.id, epoch: epoch)
        opts["ballot"] = TaskHive::Cluster::Ballot.new(round, "test").to_value
        voter.execute(TaskHive::Wire::Request.new(op, value: value, opts: opts), forwarded: true).as(Hash(String, TaskHive::Value))["status"]
      end
      ping = -> do
        request = TaskHive::Wire::Request.new("cluster.ping", opts: options(from: primary.id, to: voter.id, epoch: epoch - 1, settled: 0_i64, permit: true, heard: Hash(String, TaskHive::Value).new))
        voter.execute(request, forwarded: true).as(Hash(String, TaskHive::Value))["permit"]
      end

      draft = voter.manifest.copy
      draft.epoch = epoch
      draft.author = "test"
      # Nodes may always give away what is theirs.
      draft.proposer = voter.id
      draft.nodes[primary.id] = draft.nodes[primary.id].copy_with(suspended: true)
      slot = draft.slots.find! { |assignment| assignment.primary == primary.id }
      slot.promote(slot.in_sync.first, keep_old: false)

      ask.call("cluster.prepare", nil).should eq "ok"
      ping.call.should be_true
      ask.call("cluster.accept", draft.encode).should eq "early"
      # As soon as it has agreed, there are no more permits. The other nodes still ask for
      # some, so this only works once they have stopped.
      cluster.servers[1].abort
      cluster.servers[2].abort
      eventually do
        # The voter makes proposals, too, with ever higher ballots.
        round += 1_000_000
        ask.call("cluster.prepare", nil) == "ok" && ask.call("cluster.accept", draft.encode) == "ok"
      end
      ping.call.should be_false
    end
  end

  it "finishes a decision to replace a node that is back by then" do
    with_cluster(4, lease_ttl: 10.seconds) do |cluster|
      client = cluster.client(cluster.servers[0])
      100.times { |i| client.incr("k#{i}") }
      voter, primary = cluster.node(cluster.servers[0]), cluster.node(cluster.servers[1])
      # Half of the nodes have voted for this so far, and everybody responds again.
      draft = voter.manifest.copy
      epoch = draft.epoch += 1
      draft.author = "test"
      draft.proposer = voter.id
      draft.nodes[primary.id] = draft.nodes[primary.id].copy_with(suspended: true, since: epoch)
      draft.slots.each do |assignment|
        assignment.in_sync.reject!(primary.id)
        next unless assignment.primary == primary.id
        assignment.promote(assignment.in_sync.first, keep_old: false)
      end
      {voter, primary}.each do |node|
        council = node.@council
        council.@mutex.synchronize do
          council.@vote.turn_to(epoch)
          council.@vote.accept(TaskHive::Cluster::Ballot.new(1_000_i64, voter.id), draft).should be_true
          council.@vote.shun([primary.id])
        end
      end
      eventually(3.seconds) { cluster.servers.all? { |server| cluster.node(server).manifest.epoch >= epoch } }
      cluster.settle
      voter.manifest.voters.size.should eq 4
      100.times { |i| client.incr("k#{i}").should eq 2 }
    end
  end

  it "shuts out a node before its slots are loaded from the object store" do
    with_cluster(3, replication_factor: 1, lease_ttl: 10.seconds) do |cluster|
      lost = cluster.node(cluster.servers[1]).id
      path = (0..).each.map { |i| "k#{i}" }.find! { |name| cluster.primary(name) == cluster.servers[1] }
      client = cluster.client(cluster.servers[0])
      client.incr(path).should eq 1
      # It may have got the slot just now. Until the others know that it had stored everything from
      # before that, they would have to wait for its lease.
      others = [cluster.servers[0], cluster.servers[2]].map { |server| cluster.node(server) }
      eventually { others.all? { |node| node.@council.@lines[lost].settled >= node.manifest.epoch } }
      cluster.servers[1].abort
      client.incr(path).should eq 2

      # Whatever it was still writing would fail.
      storage = TaskHive::Storage::ObjectStorage.new(cluster.store)
      store = TaskHive::Storage::SlotStore.new(storage)
      last = store.last_segment(lost)
      store.write_segment(lost, last, [] of TaskHive::Storage::SlotStore::Section).should be_false
      storage.get?(storage.list("log/#{lost}/").last).not_nil!.size.should be < 30
    end
  end

  it "only trusts a backup that has heard from the primary in this term" do
    budget = TaskHive::Cluster::LogBudget.new
    engine = TaskHive::Engine.new
    dispatcher = TaskHive::Commands::Dispatcher.new(engine)
    slot = TaskHive::Cluster::Slot.new(engine.shards[0], dispatcher, budget, -> { true })
    upstream = TaskHive::Cluster::Upstream.new("a")
    none = [] of TaskHive::Cluster::Entry
    slot.follow(3_i64)
    slot.vouches?(3_i64).should be_false
    slot.append(upstream, 3_i64, 7_i64, 2_i64, 7_i64, none)[0].should eq "mismatch"
    slot.vouches?(3_i64).should be_false
    slot.append(upstream, 3_i64, 7_i64, 2_i64, 7_i64, none, journal: true)[0].should eq "journal"
    slot.vouches?(3_i64).should be_true
    slot.vouches?(4_i64).should be_false
    # It can't take over alone, though.
    slot.take_over(4_i64).should be_false
    slot.follow(4_i64)
    slot.vouches?(4_i64).should be_false
  end

  it "only trusts a backup that has everything from before it became one" do
    engine = TaskHive::Engine.new
    dispatcher = TaskHive::Commands::Dispatcher.new(engine)
    slot = TaskHive::Cluster::Slot.new(engine.shards[0], dispatcher, TaskHive::Cluster::LogBudget.new, -> { true })
    upstream = TaskHive::Cluster::Upstream.new("a")
    writes = (1_i64..3_i64).map { |seq| TaskHive::Cluster::Entry.new(seq, 1_i64, Time.utc, TaskHive::Wire::Codec.encode_request(TaskHive::Wire::Request.new("incr", "n"))) }
    slot.follow(1_i64)
    slot.append(upstream, 1_i64, 0_i64, 0_i64, 0_i64, writes[0, 1], committed: 1_i64, epoch: 5_i64)[0].should eq "ok"
    slot.vouches?(1_i64, 5_i64).should be_true
    # Another node was the backup in the meantime.
    slot.vouches?(1_i64, 7_i64).should be_false
    slot.append(upstream, 1_i64, 1_i64, 1_i64, 0_i64, writes[1, 1], committed: 3_i64, epoch: 7_i64)[0].should eq "ok"
    slot.vouches?(1_i64, 7_i64).should be_false
    slot.append(upstream, 1_i64, 2_i64, 1_i64, 0_i64, writes[2, 1], committed: 3_i64, epoch: 7_i64)[0].should eq "ok"
    slot.vouches?(1_i64, 7_i64).should be_true
  end

  it "doesn't go back to an earlier state that arrives late" do
    engine = TaskHive::Engine.new
    dispatcher = TaskHive::Commands::Dispatcher.new(engine)
    slot = TaskHive::Cluster::Slot.new(engine.shards[0], dispatcher, TaskHive::Cluster::LogBudget.new, -> { true })
    upstream = TaskHive::Cluster::Upstream.new("a")
    writes = (1_i64..3_i64).map { |seq| TaskHive::Cluster::Entry.new(seq, 1_i64, Time.utc, TaskHive::Wire::Codec.encode_request(TaskHive::Wire::Request.new("incr", "n"))) }
    loaded = [] of String
    slot.follow(1_i64)
    slot.append(upstream, 1_i64, 0_i64, 0_i64, 0_i64, writes)[0].should eq "ok"
    slot.install(upstream, 1_i64, 2_i64, 1_i64, 0_i64) { loaded << "old" }.should eq "ok"
    slot.log.last_seq.should eq 3
    loaded.should be_empty
    # A journal has nothing to do with what came before it.
    slot.append(upstream, 1_i64, 9_i64, 1_i64, 9_i64, writes[0, 0])[0].should eq "mismatch"
    slot.append(upstream, 1_i64, 9_i64, 1_i64, 9_i64, writes[0, 0], journal: true)[0].should eq "journal"
    slot.install(upstream, 1_i64, 5_i64, 1_i64, 5_i64) { loaded << "old" }.should eq "retry"
    slot.install(upstream, 1_i64, 9_i64, 1_i64, 9_i64) { loaded << "new" }.should eq "ok"
    loaded.should eq ["new"]
  end

  it "doesn't take a replica that had to start over for one that has everything" do
    engine = TaskHive::Engine.new
    dispatcher = TaskHive::Commands::Dispatcher.new(engine)
    primary = TaskHive::Cluster::Slot.new(engine.shards[0], dispatcher, TaskHive::Cluster::LogBudget.new, -> { true })
    primary.start_loading(1_i64)
    primary.finish_loading(1_i64) { 0_i64 }
    nobody = Array(String).new
    primary.replicas(nobody, ["r"], held_since: {"r" => 5_i64})
    primary.write(TaskHive::Wire::Request.new("set", "a", 1_i64), Time.utc)

    # It is dropped and added again while its confirmation is on the way.
    primary.replicas(nobody, ["r"], held_since: {"r" => 7_i64})
    primary.acknowledge("r", 1_i64, 1_i64, since: 5_i64)
    primary.acked("r").should be_nil
    primary.join("r", 7_i64).should be_false
    # What it has now counts, but not if it is dropped once more without the primary knowing.
    primary.acknowledge("r", 1_i64, 1_i64, since: 7_i64)
    primary.join("r", 5_i64).should be_false
    primary.join("r", 7_i64).should be_true
    primary.replicas(nobody, ["r"], held_since: {"r" => 9_i64})
    primary.acked("r").should be_nil
    primary.join("r", 9_i64).should be_false
  end

  it "accepts nothing that is meant for a copy it has dropped" do
    engine = TaskHive::Engine.new
    dispatcher = TaskHive::Commands::Dispatcher.new(engine)
    slot = TaskHive::Cluster::Slot.new(engine.shards[0], dispatcher, TaskHive::Cluster::LogBudget.new, -> { true })
    upstream = TaskHive::Cluster::Upstream.new("a")
    none = [] of TaskHive::Cluster::Entry
    slot.follow(1_i64, 5_i64)
    slot.append(upstream, 1_i64, 0_i64, 0_i64, 0_i64, none, since: 5_i64)[0].should eq "ok"
    slot.leave
    slot.follow(1_i64, 7_i64)
    slot.append(upstream, 1_i64, 0_i64, 0_i64, 0_i64, none, since: 5_i64)[0].should eq "retry"
    slot.install(upstream, 1_i64, 3_i64, 1_i64, 3_i64, 5_i64) { }.should eq "retry"
    # It must not become the primary with nothing.
    slot.take_over(2_i64).should be_false
    slot.append(upstream, 1_i64, 0_i64, 0_i64, 0_i64, none, since: 7_i64)[0].should eq "ok"
    slot.take_over(2_i64).should be_true
  end
end
