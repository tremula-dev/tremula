require "file_utils"
require "./cluster_helper"
require "../src/tremula/backup_command"

private alias Backup = Tremula::Storage::Backup
private alias ObjectStorage = Tremula::Storage::ObjectStorage

private def memory : ObjectStorage
  ObjectStorage.new(ObjectStore::MemoryObjectStore.new, label: "memory")
end

private def fill(client : Tremula::Client) : Nil
  30.times { |i| client.set("k#{i}", options(number: i.to_i64, list: [1_i64, "x"] of Tremula::Value)) }
  50.times { |i| client.set("sessions.s#{i}", options(user: "u#{i}"), ttl_ms: 600_000_i64) }
  client.stream_add("log", "hello")
  client.stream_group_create("log", "g", "0-0")
  client.zset_add("rank", "p1", 99.5)
  client.set_add("set", ["a", "b"] of Tremula::Value)
  client.bit_set("bits", 9_i64, 1_i64)
  client.index_create("by_user", "sessions", "user")
end

private def check(client : Tremula::Client) : Nil
  30.times { |i| client.get("k#{i}").should eq({"number" => i, "list" => [1, "x"]}) }
  client.get("sessions").as(Hash(String, Tremula::Value)).size.should eq 50
  50.times do |i|
    client.get("sessions.s#{i}.user").should eq "u#{i}"
    client.pttl("sessions.s#{i}").should be_close(590_000, 10_000)
  end
  client.stream_len("log").should eq 1
  client.stream_group_read("log", "g", "me").size.should eq 1
  client.zset_score("rank", "p1").should eq 99.5
  client.set_members("set").should eq Set{"a", "b"}
  client.bit_get("bits", 9_i64).should eq 1
  client.index_query("by_user", "u7").should eq ["sessions.s7"]
  client.children(".").sort.should eq (["bits", "log", "rank", "sessions", "set"] + (0...30).map { |i| "k#{i}" }).sort
end

# Runs a node on `storage` until the block returns.
private def with_node(storage : ObjectStorage, &)
  settings = Tremula::Cluster::Settings.new
  settings.poll_interval = 50.milliseconds
  settings.write_consistency = "eventual"
  server = Tremula::Server.new(port: 0, storage: storage, settings: settings, workers: 2)
  spawn server.start
  begin
    eventually { server.cluster.not_nil!.ready? }
    client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
    yield client, server.cluster.not_nil!
    client.close
  ensure
    server.close
  end
end

describe Backup do
  it "has everything that was confirmed, while the cluster goes on" do
    with_cluster(2) do |cluster|
      client = cluster.client(cluster.servers[0])
      fill(client)
      client.save
      client.set("k3", 1_i64)
      client.set("k3", options(number: 3_i64, list: [1_i64, "x"] of Tremula::Value), consistency: "durable")
      target = memory
      info = Backup.new(target).create(ObjectStorage.new(cluster.store))
      # This isn't part of it.
      client.flush

      info.skipped.should be_empty
      info.bytes.should be > 0
      Backup.new(target).verify(info).should be > 0
      # Nobody can use it to get into the cluster.
      secret = cluster.manifest.secret
      target.list("").each { |name| String.new(target.get?(name).not_nil!).includes?(secret).should be_false }

      into = memory
      Backup.new(target).restore(info, into)
      with_node(into) do |restored, node|
        check(restored)
        node.manifest.slot_count.should eq 16
        node.manifest.secret.should_not eq secret
        # It is a cluster like any other.
        restored.set("k3", 4_i64, consistency: "durable")
        node.checkpoint_all
      end
      with_node(into) { |restored, _| restored.get("k3").should eq 4 }
    end
  end

  it "divides the data into another number of slots, or in another way" do
    with_cluster(1) do |cluster|
      fill(cluster.client(cluster.servers[0]))
      cluster.client(cluster.servers[0]).save
      target = memory
      info = Backup.new(target).create(ObjectStorage.new(cluster.store))
      [
        {slots: 64, rules: nil}, {slots: 24, rules: nil}, {slots: 1, rules: nil}, {slots: 7, rules: nil},
        {slots: 32, rules: Hash(String, Int32).new}, {slots: nil, rules: {"sessions" => 2, "k1" => 2}},
      ].each do |change|
        into = memory
        manifest = Backup.new(target).restore(info, into, change[:slots], rules: change[:rules])
        manifest.slot_count.should eq(change[:slots] || 16)
        with_node(into) do |client, node|
          check(client)
          client.shard_rules.should eq(change[:rules] || {"sessions" => 2})
          node.engine.shards.count { |shard| shard.used_bytes > 0 }.should be > 5 if manifest.slot_count > 20
          # Everything is where it is looked for.
          client.del("sessions.s1").should eq 1
          client.incr("k5.number").should eq 6
        end
      end
    end
  end

  it "keeps the data in its format, or brings it into the latest one" do
    with_cluster(1) do |cluster|
      cluster.client(cluster.servers[0]).set("k", 1_i64, consistency: "durable")
      target, into = memory, memory
      target.formats = into.formats = 1..2
      info = Backup.new(target).create(ObjectStorage.new(cluster.store))
      older = memory
      Backup.new(target).restore(info, older).format.should eq 1
      older.formats = 1..1
      Tremula::Cluster::Control.latest(older).not_nil!.format.should eq 1
      Backup.new(target).restore(info, into, newest_format: true).format.should eq 2
      into.formats = 2..2
      Tremula::Cluster::Control.latest(into).not_nil!.format.should eq 2
      Tremula::Storage::SlotStore.new(into).recover((0...16).to_set).size.should eq 16
    end
  end

  it "refuses to divide what can't be" do
    with_cluster(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      client.set("number", 1_i64, consistency: "durable")
      target = memory
      info = Backup.new(target).create(ObjectStorage.new(cluster.store))
      into = memory
      expect_raises(ArgumentError, /number can't be divided, because it isn't a map/) { Backup.new(target).restore(info, into, default_depth: 2) }
      # That didn't make a cluster.
      Tremula::Cluster::Control.latest(into).should be_nil

      client.set("number", options(), consistency: "durable")
      info = Backup.new(target).create(ObjectStorage.new(cluster.store), "empty")
      expect_raises(ArgumentError, /number can't be kept, because it is empty/) { Backup.new(target).restore(info, memory, default_depth: 2) }
    end
  end

  it "never writes over anything" do
    with_cluster(1) do |cluster|
      source = ObjectStorage.new(cluster.store, label: "cluster")
      target = memory
      Backup.new(target).create(source, "one")
      expect_raises(ArgumentError, /a backup one already/) { Backup.new(target).create(source, "one") }
      expect_raises(ArgumentError, /cluster isn't empty/) { Backup.new(target).restore(Backup.new(target).info("one"), source) }
      expect_raises(ArgumentError, /needs a name/) { Backup.new(target).create(source, "../one") }
      expect_raises(ArgumentError, /no cluster/) { Backup.new(target).create(memory) }
      expect_raises(ArgumentError, /no backup "two"/) { Backup.new(target).info("two") }
    end
  end

  it "notices damage in the cluster and in the backup" do
    with_cluster(1) do |cluster|
      fill(cluster.client(cluster.servers[0]))
      cluster.client(cluster.servers[0]).save
      store = ObjectStore::MemoryObjectStore.new
      backups = Backup.new(ObjectStorage.new(store))
      info = backups.create(ObjectStorage.new(cluster.store), "good")

      name = store.list("backup/good/slots/").first
      store.put(name, store.get(name)[0...-1])
      expect_raises(Tremula::Storage::DamagedError) { backups.verify(info) }
      expect_raises(Tremula::Storage::DamagedError) { backups.restore(info, memory) }

      snapshot = cluster.store.list("snap/").first
      cluster.store.put(snapshot, cluster.store.get(snapshot)[0...-1])
      expect_raises(Tremula::Storage::DamagedError, /would not be complete/) { backups.create(ObjectStorage.new(cluster.store), "bad") }
      partial = backups.create(ObjectStorage.new(cluster.store), "partial", skip_damaged: true)
      partial.skipped.should eq [snapshot.split('/')[1].to_i]
      into = memory
      backups.restore(partial, into)
      with_node(into) { |client, _| client.children(".").size.should be > 20 }
    end
  end

  it "works again after a cluster has repaired what was damaged" do
    with_cluster(3) do |cluster|
      client = cluster.client(cluster.servers[0])
      fill(client)
      client.save
      # Only in segments.
      30.times { |i| client.set("k#{i}", options(number: i.to_i64, list: [1_i64, "x"] of Tremula::Value), consistency: "durable") }
      source = ObjectStorage.new(cluster.store)
      backups = Backup.new(memory)
      damage = ->(prefix : String, position : Int32) do
        names = cluster.store.list(prefix)
        names.should_not be_empty
        names.each do |name|
          bytes = cluster.store.get(name).dup
          # A segment without writes is short.
          bytes[Math.min(position, bytes.size - 1)] ^= 1
          cluster.store.put(name, bytes)
        end
      end
      # The end of the snapshots, and the start of the segments, so that nobody can tell what they have.
      damage.call("snap/", -1)
      damage.call("log/", 30)
      expect_raises(Tremula::Storage::DamagedError) { backups.create(source, "bad") }

      client.save(all: true).should eq 16
      backups.verify(backups.create(source, "good"))
      into = memory
      backups.restore(backups.info("good"), into)
      with_node(into) { |restored, _| check(restored) }

      # Nothing has changed since, and what is in order stays.
      client.save(all: true).should eq 16
      check(client)
    end
  end

  it "keeps the last ones, and finds the one for a time" do
    with_cluster(1) do |cluster|
      source, target = ObjectStorage.new(cluster.store), memory
      backups = Backup.new(target)
      cluster.client(cluster.servers[0]).set("k", 1_i64, consistency: "durable")
      times = {"a", "b", "c"}.map do |name|
        backups.create(source, name).created_at.tap { sleep 5.milliseconds }
      end
      backups.latest.name.should eq "c"
      backups.prune(14).should be_empty
      backups.latest(times[1]).name.should eq "b"
      expect_raises(ArgumentError, /no backup from/) { backups.latest(times[0] - 1.second) }

      # One was interrupted long ago, and one is just being made.
      target.create("backup/20260101T000000Z/slots/000001", "x".to_slice)
      target.create("backup/#{Time.utc.to_s(Backup::TIME)}/slots/000001", "x".to_slice)
      backups.prune(2).sort.should eq ["20260101T000000Z", "a"]
      backups.list.map(&.name).should eq ["b", "c"]
      target.list("backup/a/").should be_empty
      target.list("backup/2").size.should eq 1
      expect_raises(ArgumentError) { backups.prune(0) }
    end
  end

  it "allows retrying an interrupted custom backup and does not let partial backups evict full ones" do
    with_cluster(1) do |cluster|
      client = cluster.client(cluster.servers[0])
      client.set("k", 1_i64, consistency: "durable")
      client.save
      source, target = ObjectStorage.new(cluster.store), memory
      backups = Backup.new(target)

      # Simulate an interrupted backup with custom name "custom" (slot written, no index).
      target.create("backup/custom/slots/000000", "partial".to_slice)
      backups.create(source, "custom").name.should eq "custom"
      backups.verify(backups.info("custom"))

      # Create two newer partial backups with damaged slot skipped; pruning with keep=1 must keep "custom".
      snapshot = cluster.store.list("snap/").first
      cluster.store.put(snapshot, cluster.store.get(snapshot)[0...-1])
      sleep 5.milliseconds
      backups.create(source, "partial-1", skip_damaged: true).skipped.should_not be_empty
      sleep 5.milliseconds
      backups.create(source, "partial-2", skip_damaged: true).skipped.should_not be_empty
      backups.prune(1)
      backups.list.map(&.name).should contain("custom")
    end
  end
end

describe Tremula::BackupCommand do
  it "backs up and restores" do
    directory = File.tempname("tremula", "backup")
    Dir.mkdir(directory)
    begin
      run = ->(command : String, arguments : Array(String)) { String.build { |io| Tremula::BackupCommand.run(command, arguments, io) } }
      store, backups = "file://#{directory}/store", "file://#{directory}/backups"
      with_node(ObjectStorage.open(store)) { |client, _| fill(client) }
      run.call("backup", ["--store=#{store}", "--to=#{backups}", "--name=one"]).should match(/^one  .* of 256 slots in use$/)
      run.call("backup", ["--store=#{store}", "--to=#{backups}", "--keep=1"]).should contain "Deleted one"
      run.call("backup", ["--to=#{backups}", "--list"]).lines.size.should eq 1
      run.call("backup", ["--to=#{backups}", "--verify=latest"]).should contain "all of it can be read"
      run.call("restore", ["--from=#{backups}", "--store=file://#{directory}/new", "--slots=8", "--shard-depth=sessions=2"]).should contain "into 8 slots"
      with_node(ObjectStorage.open("file://#{directory}/new")) { |client, _| check(client) }

      expect_raises(Tremula::BackupCommand::Usage, /--to is missing/) { run.call("backup", ["--store=#{store}"]) }
      expect_raises(Tremula::BackupCommand::Usage, /Unknown argument --what/) { run.call("restore", ["--what"]) }
    ensure
      FileUtils.rm_rf(directory)
    end
  end
end
