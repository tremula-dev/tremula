require "./network_helper"

private def keys(count : Int32 = 24) : Array(String)
  Array.new(count) { |i| "k#{i}" }
end

# Runs a workload, during which the block breaks something and repairs it.
private def under_workload(cluster : SplitCluster, keys : Array(String) = keys(), consistency : String = "replicated", & : Workload ->) : Nil
  load = Workload.new(cluster, keys, consistency)
  sleep 200.milliseconds
  yield load
  load.stop
  cluster.settle
  load.check
  cluster.check_copies
end

# How many times the manifest changes during `span`.
private def changes(cluster : TestCluster, span : Time::Span) : Int64
  epoch = -> { cluster.alive.max_of { |server| cluster.node(server).control.manifest.epoch } }
  before = epoch.call
  sleep span
  epoch.call - before
end

# Waits until clients at exactly one of the groups get writes done.
private def progress_in_one(load : Workload, groups : Array(Array(Tremula::Server))) : Nil
  eventually(10.seconds) do
    load.reset
    sleep 200.milliseconds
    groups.count { |group| group.all? { |server| load.finished[server] > 5 } } == 1
  end
  load.reset
  sleep 200.milliseconds
  # The writers may all wait for slots that aren't available yet.
  active = -> { groups.count { |group| group.any? { |server| load.finished[server] > 0 } } }
  eventually { active.call > 0 }
  active.call.should eq 1
end

describe "A network split" do
  it "lets only the majority use a newer format, and the rest follows" do
    with_split_cluster(5, lease_ttl: 10.seconds) do |cluster|
      a, b, c, d, e = cluster.servers
      under_workload(cluster) do |load|
        cluster.split([a, b, c], [d, e])
        sleep 600.milliseconds
        expect_raises(Tremula::Error) { cluster.node(d).upgrade }
        cluster.manifest.format.should eq 1
        cluster.client(a).cluster_upgrade["format"].should eq 2
        load.progress([a, b, c])
        cluster.heal
        eventually { cluster.alive.all? { |server| cluster.node(server).manifest.format == 2 } }
        load.progress([a, b, c, d, e])
      end
    end
  end

  {TestLink::State::Dropping, TestLink::State::Refusing}.each do |state|
    it "doesn't stop the majority, and keeps everything (#{state})" do
      with_split_cluster(3, lease_ttl: 10.seconds) do |cluster|
        a, b, c = cluster.servers
        under_workload(cluster) do |load|
          cluster.split([a, b], [c], state: state)
          sleep 600.milliseconds
          cluster.manifest.voters.sort.should eq [cluster.node(a).id, cluster.node(b).id].sort!
          cluster.node(c).slots.none?(&.writable?).should be_true
          load.progress([a, b])
          load.finished[c].should eq 0
          cluster.heal
          load.progress([a, b, c])
        end
      end
    end

    it "loses nothing if all copies of a slot are on the smaller side (#{state})" do
      with_split_cluster(5, lease_ttl: 10.seconds) do |cluster|
        a, b, c, d, e = cluster.servers
        under_workload(cluster, keys(40)) do |load|
          cluster.split([a, b, c], [d, e], state: state)
          # The object store has everything, so the others can go on soon. On a busy machine, some of
          # them may have been given up just before the split, so that the other side has the majority.
          sleep 500.milliseconds
          winners = [[a, b, c], [d, e]].find! do |side|
            ids = side.map { |server| cluster.node(server).id }
            cluster.manifest.voters.all? { |id| ids.includes?(id) }
          end
          load.progress(winners, 100)
          ids = winners.map { |server| cluster.node(server).id }
          eventually { cluster.manifest.slots.all? { |slot| slot.primary.in?(ids) } }
          cluster.heal
        end
      end
    end

    it "loses nothing if that side can't reach the object store either (#{state})" do
      with_split_cluster(5, lease_ttl: 2.seconds) do |cluster|
        a, b, c, d, e = cluster.servers
        under_workload(cluster, keys(40)) do |load|
          # Nobody else can know what these two have confirmed, until they are back.
          load.gaps = true
          {d, e}.each { |server| cluster.stores[server].unreachable = true }
          cluster.split([a, b, c], [d, e], state: state)
          # Until their leases are over, and the others go on without them.
          eventually(10.seconds) { cluster.manifest.slots.all? { |slot| slot.primary.in?({a, b, c}.map { |server| cluster.node(server).id }) } }
          sleep 300.milliseconds
          {d, e}.each { |server| cluster.stores[server].unreachable = false }
          cluster.heal
        end
      end
    end

    it "lets one half go on (#{state})" do
      with_split_cluster(4, lease_ttl: 10.seconds) do |cluster|
        a, b, c, d = cluster.servers
        under_workload(cluster) do |load|
          cluster.split([a, b], [c, d], state: state)
          progress_in_one(load, [[a, b], [c, d]])
          cluster.heal
        end
      end
    end
  end

  it "lets one of several parts go on, even if none has a majority" do
    with_split_cluster(5, lease_ttl: 10.seconds) do |cluster|
      a, b, c, d, e = cluster.servers
      under_workload(cluster) do |load|
        cluster.split([a, b], [c, d], [e])
        progress_in_one(load, [[a, b], [c, d], [e]])
        cluster.heal
      end
    end
  end

  it "can be followed by another one" do
    with_split_cluster(5, lease_ttl: 10.seconds) do |cluster|
      a, b, c, d, e = cluster.servers
      under_workload(cluster) do |_|
        cluster.split([a, b, c], [d, e])
        sleep 600.milliseconds
        cluster.split([a, d, e], [b, c])
        sleep 1.5.seconds
        cluster.heal
        sleep 300.milliseconds
        cluster.split([c, d, e, b], [a])
        sleep 600.milliseconds
        cluster.heal
      end
    end
  end

  it "doesn't lose eventual writes of a node that is cut off" do
    with_split_cluster(3, lease_ttl: 10.seconds) do |cluster|
      a, b, c = cluster.servers
      under_workload(cluster, consistency: "eventual") do |_|
        cluster.split([a, b], [c])
        sleep 600.milliseconds
        cluster.heal
        sleep 300.milliseconds
        cluster.split([b, c], [a])
        sleep 600.milliseconds
        cluster.heal
      end
    end
  end
end

describe "A link that fails between two nodes" do
  {3, 5}.each do |size|
    it "doesn't change who is in charge of what, in a cluster of #{size}" do
      # A machine that does a lot else holds up nodes for longer than the usual 60 ms all the time.
      with_split_cluster(size, failover_timeout: 240.milliseconds, lease_ttl: 10.seconds) do |cluster|
        a, b = cluster.servers
        under_workload(cluster) do |load|
          failovers_before = cluster.servers.sum { |server| cluster.node(server).control.failovers.value }
          cluster.cut(a, b)
          sleep 800.milliseconds
          # Copies may move once, but then nothing does any more. A node that really was held up for
          # longer than the timeout is replaced here, too, and needs a moment to come back.
          eventually(10.seconds) { changes(cluster, 500.milliseconds) == 0 && cluster.manifest.nodes.each_value.none?(&.suspended) }
          (cluster.servers.sum { |server| cluster.node(server).control.failovers.value } - failovers_before).should be <= 1
          load.progress(cluster.servers)
          cluster.heal
        end
      end
    end
  end

  it "holds up writes only for a moment" do
    with_split_cluster(4, lease_ttl: 10.seconds) do |cluster|
      a, b = cluster.servers
      under_workload(cluster) do |load|
        load.reset
        cluster.cut(a, b)
        sleep 1.second
        # Normally, it is about 150.
        cluster.servers.each { |server| load.longest[server].should be < 1000 }
        cluster.heal
      end
    end
  end

  it "can lose just the replies" do
    with_split_cluster(4, lease_ttl: 10.seconds) do |cluster|
      a, b = cluster.servers
      under_workload(cluster) do |load|
        cluster.link(a, b).set(:dropping, replies_only: true)
        sleep 500.milliseconds
        load.progress(cluster.servers)
        cluster.heal
      end
    end
  end
end

# Breaks and repairs things at random for a few seconds.
private def break_at_random(cluster : SplitCluster, rng : Random, store_too : Bool) : Nil
  12.times do
    sleep rng.rand(50..500).milliseconds
    state = {TestLink::State::Dropping, TestLink::State::Refusing}.sample(rng)
    case rng.rand(store_too ? 6 : 5)
    when 0
      cluster.heal
    when 1, 2
      nodes = cluster.servers.shuffle(rng)
      size = rng.rand(1..nodes.size // 2)
      cluster.split(nodes[...size], nodes[size..], state: state)
    when 3
      a, b = cluster.servers.sample(2, rng)
      cluster.cut(a, b, state)
    when 4
      a, b = cluster.servers.sample(2, rng)
      cluster.link(a, b).set(:dropping, replies_only: rng.next_bool)
    else
      store = cluster.stores[cluster.servers.sample(rng)]
      store.unreachable = !store.unreachable?
    end
  end
end

describe "A cluster with an unreliable network" do
  {false, true}.each do |store_too|
    # More of them can find what is rare: SPLIT_SEEDS=200
    (ENV["SPLIT_SEEDS"]?.try(&.to_i) || 6).times do |seed|
      it "never loses or repeats a write#{", even if the object store fails, too" if store_too} (#{seed})" do
        rng = Random.new(seed)
        with_split_cluster(rng.rand(3..5), lease_ttl: 1.5.seconds) do |cluster|
          load = Workload.new(cluster, keys(16))
          load.gaps = store_too
          break_at_random(cluster, rng, store_too)
          cluster.stores.each_value(&.unreachable = false)
          cluster.heal
          load.stop
          cluster.settle
          # Writes that were missing for a while are back once nobody keeps any for others.
          eventually { cluster.alive.none? { |server| cluster.node(server).lost_writes? } } if store_too
          load.check
          cluster.check_copies
        end
      end
    end
  end
end
