require "./cluster_helper"

private alias Control = TaskHive::Cluster::Control
private alias Lease = TaskHive::Cluster::Lease

private def settings : TaskHive::Cluster::Settings
  settings = TaskHive::Cluster::Settings.new
  settings.slots = 4
  settings
end

describe TaskHive::Cluster::Control do
  it "creates a cluster only once" do
    storage = TaskHive::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
    found = Channel(String).new
    8.times { spawn { found.send(Control.open(storage, settings).manifest.secret) } }
    Array.new(8) { found.receive }.uniq.size.should eq 1
    storage.list("manifest/").size.should eq 1
  end

  it "loses no changes that are made at the same time" do
    storage = TaskHive::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
    done = Channel(Nil).new
    5.times do |i|
      control = Control.open(storage, settings)
      spawn do
        10.times do |j|
          control.update do |draft|
            draft.rules["r#{i}x#{j}"] = 1
            true
          end
        end
        done.send(nil)
      end
    end
    5.times { done.receive }
    manifest = Control.latest(storage).not_nil!
    manifest.rules.size.should eq 50
    manifest.epoch.should eq 51
  end

  it "recognizes its own change if the object store only seemed to fail" do
    faulty = FaultyStore.new(ObjectStore::MemoryObjectStore.new)
    control = Control.open(TaskHive::Storage::ObjectStorage.new(faulty), settings)
    failures = 2
    faulty.after_create = ->(_name : String) do
      raise ObjectStore::Error.new("connection lost") if (failures -= 1) >= 0
    end
    runs = 0
    control.update do |draft|
      runs += 1
      draft.rules["a"] = 1
      true
    end
    runs.should eq 1
    control.manifest.epoch.should eq 2
    control.manifest.rules.should eq({"a" => 1})
  end

  it "doesn't overwrite newer manifests when old ones are gone" do
    storage = TaskHive::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
    sleeper = Control.open(storage, settings)
    control = Control.open(storage, settings)
    250.times { |i| control.update { |draft| draft.rules["r#{i}"] = 1; true } }
    now = TaskHive::Cluster.clock
    control.prune(now)
    control.prune(now + Control::MAX_BLIND_MS)
    # Someone could still try to create one of them.
    sleeper.update { |draft| draft.rules["late"] = 1; true }
    control.refresh.rules.size.should eq 251
    control.prune(now + Control::MAX_BLIND_MS * 3)
    # One more than was old at the first time.
    storage.list("manifest/").size.should eq Control::KEEP + 1
    Control.latest(storage).not_nil!.rules.size.should eq 251
  end
end

describe TaskHive::Cluster::Lease do
  it "can't be renewed once another node has ended it" do
    storage = TaskHive::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
    lease = Lease.new(storage, "a~1", 100_i64)
    watch = TaskHive::Cluster::LeaseWatch.new(storage, 100_i64)
    lease.valid?.should be_false
    5.times do
      lease.renew { }
      watch.observe(["a~1"])
      watch.expired?("a~1").should be_false
      watch.revoke("a~1").should be_false
      sleep 40.milliseconds
    end
    lease.valid?.should be_true

    sleep 250.milliseconds
    lease.valid?.should be_false
    watch.observe(["a~1"])
    watch.expired?("a~1").should be_true
    # It was only slow, and is back just in time.
    lease.renew { }
    watch.revoke("a~1").should be_false

    watch.observe(["a~1"])
    sleep 250.milliseconds
    watch.observe(["a~1"])
    watch.revoke("a~1").should be_true
    expect_raises(Lease::Revoked) { lease.renew { } }
    lease.valid?.should be_false
  end

  it "counts from when the renewal started, and survives failures that aren't any" do
    faulty = FaultyStore.new(ObjectStore::MemoryObjectStore.new)
    lease = Lease.new(TaskHive::Storage::ObjectStorage.new(faulty), "a~1", 200_i64)
    faulty.after_create = ->(_name : String) do
      sleep 100.milliseconds
      raise ObjectStore::Error.new("connection lost")
    end
    expect_raises(ObjectStore::Error) { lease.renew { } }
    lease.valid?.should be_false
    faulty.after_create = nil
    lease.renew { }
    lease.valid?.should be_true
    sleep 110.milliseconds
    lease.valid?.should be_false
  end

  it "tells whether a node that is over has come back with what it had" do
    storage = TaskHive::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
    first, second = Lease.new(storage, "a~1", 50_i64), Lease.new(storage, "b~1", 50_i64)
    watch = TaskHive::Cluster::LeaseWatch.new(storage, 50_i64)
    {first, second}.each(&.renew { })
    watch.observe(["a~1", "b~1"])
    sleep 200.milliseconds
    # Others may have to wait for it for longer.
    watch.revoke("a~1", longer: 60_000_i64).should be_false
    watch.revoke("a~1").should be_true
    watch.returned?("a~1").should be_false

    again = TaskHive::Cluster::LeaseWatch.new(storage, 50_i64)
    # Whether someone has ended the lease or not.
    {"a~1", "b~1"}.each do |id|
      again.bury(id)
      {watch.ended?(id), watch.returned?(id), watch.revoke(id, longer: 60_000_i64)}.should eq({true, true, true})
    end
    expect_raises(Lease::Revoked) { second.renew { } }
    again.bury("c~1")
    watch.returned?("c~1").should be_false
  end

  it "asks before it becomes valid again" do
    lease = Lease.new(TaskHive::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new), "a~1", 50_i64)
    lease.renew { }
    lease.renew { fail "It is still valid" }
    sleep 60.milliseconds
    expect_raises(Lease::Revoked) { lease.renew { raise Lease::Revoked.new("replaced") } }
    lease.valid?.should be_false
  end
end
