require "file_utils"
require "./cluster_helper"
require "./objects/slot_copy"

private alias FormatError = Tremula::Storage::FormatError
private alias Format = Tremula::Storage::Format
private alias Manifest = Tremula::Cluster::Manifest
private alias Objects = Tremula::Objects
private alias Codec = Tremula::Wire::Codec
private alias ValueMap = Hash(String, Tremula::Value)

private def methods_only : Objects::Classes
  Objects::Classes.new.tap { |all| all.gates << Objects::MethodsGate.new(Objects::Pattern.new("orders.*")) }
end

private def manifest(format : Int32, plugins = Array(Objects::Plugin).new) : Manifest
  Manifest.new(
    [Tremula::Cluster::Assignment.new], 1, 1, 1_000_i64, Hash(String, Int32).new, format: format, plugins: plugins,
    indexes: [Tremula::Cluster::IndexDefinition.new("by_user", "sessions", "user")]
  ).tap { |result| result.nodes["a"] = Tremula::Cluster::NodeInfo.new("a", "a", "localhost", 1) }
end

private def with_file(& : String ->) : Nil
  directory = File.tempname("tremula", "format")
  Dir.mkdir_p(directory)
  begin
    yield directory
  ensure
    FileUtils.rm_rf(directory)
  end
end

private def disk_log(directory : String, format : Int32) : Tremula::Cluster::DiskLog
  Tremula::Cluster::DiskLog.new(directory, "secret", format: format)
end

private def leftovers(directory : String) : Array(Tremula::Cluster::DiskLog::Leftover)
  log = disk_log(directory, 2)
  log.leftovers
ensure
  log.try(&.close)
end

private def header(directory : String) : String
  File.open(Dir.glob("#{directory}/*.log").max, &.gets.not_nil!)
end

# Runs a block when slots are looked for the first time.
private class UpgradingStore < ObjectStore::MemoryObjectStore
  property upgrade : Proc(Nil)?

  def list(prefix : String = "") : Array(String)
    if prefix.starts_with?("snap/") && (upgrade = @upgrade)
      @upgrade = nil
      upgrade.call
    end
    super
  end
end

describe "The format of what is stored" do
  describe "in the manifest" do
    it "has plugins only if all nodes know them" do
      # Exactly what version 1 has. Older versions would lose anything else without a word.
      Codec.decode_value(manifest(1).encode).as(ValueMap).keys.should eq %w[
        format epoch author proposer failover_ms replication_factor default_depth lease_ttl_ms secret rules indexes nodes slots
      ]
      plugins = methods_only.plugins
      Manifest.decode(manifest(2, plugins).encode).plugins.should eq plugins
      Manifest.decode(manifest(2, plugins).copy.encode).plugins.should eq plugins
      Manifest.decode(manifest(1).encode).plugins.should be_empty
      expect_raises(FormatError, "no place for plugins") { manifest(1, plugins).encode }
    end

    it "is never read without what is new" do
      change = ->(edit : ValueMap ->) do
        raw = Codec.decode_value(manifest(2).encode).as(ValueMap)
        edit.call(raw)
        Codec.encode_value(raw)
      end
      list = ->(value : Tremula::Value) { value.as(Array(Tremula::Value)) }
      {
        change.call(->(raw : ValueMap) { raw["zones"] = 1_i64; nil })                                        => "zones",
        change.call(->(raw : ValueMap) { raw["nodes"].as(ValueMap)["a"].as(ValueMap)["zone"] = 1_i64; nil }) => "zone",
        change.call(->(raw : ValueMap) { list.call(list.call(raw["slots"])[0]) << 1_i64; nil })              => "10 parts",
        change.call(->(raw : ValueMap) { list.call(list.call(raw["indexes"])[0]) << "x"; nil })              => "4 parts",
      }.each { |bytes, what| expect_raises(FormatError, what) { Manifest.decode(bytes) } }
    end
  end

  describe "in the log" do
    it "stops a copy that doesn't know a write" do
      copy = SlotCopy.new(Objects::Classes::NONE)
      payload = Codec.encode_request(Tremula::Wire::Request.new("graph.link", "a.b", 1_i64))
      entry = Tremula::Cluster::Entry.new(1_i64, 1_i64, Time.utc, payload)
      expect_raises(FormatError, "graph.link") { copy.slot.repeat(entry) }
      copy.last_seq.should eq 0
      raw = entry.to_value.as(Array(Tremula::Value))
      raw = raw + [nil.as(Tremula::Value)] * (5 - raw.size)
      expect_raises(FormatError, "5 parts") { Tremula::Cluster::Entry.from_value(1_i64, raw) }
    end

    it "goes on after a batch that has failed because of what a client has sent" do
      copy = SlotCopy.new(Objects::Classes::NONE).lead
      copy.write("set", "a", 1_i64, {idle_ttl_ms: 60_000_i64})
      # Reading restarts the idle expiry, so this is recorded.
      copy.after(1.second)
      ops = [["get", "a"].map(&.as(Tremula::Value)).as(Tremula::Value), ["graph.link", "a", 1_i64].map(&.as(Tremula::Value)).as(Tremula::Value)] of Tremula::Value
      copy.refused("batch", nil, ops).should_not be_nil
      copy.write("set", "b", 1_i64)
      copy.check_copies
    end

    it "stops at a state with more parts" do
      copy = SlotCopy.new(Objects::Classes::NONE).lead
      copy.write("set", "a", 1_i64)
      state = copy.slot.dump[0].as(Array(Tremula::Value)) + [Array(Tremula::Value).new.as(Tremula::Value), 1_i64.as(Tremula::Value)]
      state.size.should eq 5
      other = SlotCopy.new(Objects::Classes::NONE)
      expect_raises(FormatError, "5 parts") { other.slot.load(state) { Array(String).new } }
      expect_raises(FormatError, "5 parts") { other.slot.load_cbor(Codec.encode_value(state)) { Array(String).new } }
    end
  end

  describe "in the journal" do
    it "is in the first line, from the second format on" do
      with_file do |directory|
        log = disk_log(directory, 1)
        log.start("a-1")
        header(directory).should start_with "tremula-journal "
        log.format = 2
        header(directory).should start_with "tremula-journal-2 "
        log.close
        # Files of both kinds can be there after a crash.
        Dir.glob("#{directory}/*.log").size.should eq 2
        leftovers(directory).should be_empty
      end
    end

    it "is never taken for damage, or thrown away" do
      with_file do |directory|
        log = disk_log(directory, 1)
        log.start("a-1")
        log.close
        path = Dir.glob("#{directory}/*.log")[0]
        original = File.read(path)

        content = Bytes[99, 1, 0, 0, 0, 7]
        File.open(path, "a") do |file|
          file.write_bytes(content.size.to_u32, IO::ByteFormat::LittleEndian)
          file.write_bytes(Digest::CRC32.checksum(content), IO::ByteFormat::LittleEndian)
          file.write(content)
        end
        expect_raises(FormatError, "kind of record") { leftovers(directory) }

        newer = original.sub("tremula-journal ", "tremula-journal-9 ")
        File.write(path, newer)
        expect_raises(FormatError, "format 9") { leftovers(directory) }
        File.read(path).should eq newer
      end
    end
  end

  describe "of a cluster" do
    it "keeps plugins out until all nodes know them" do
      cluster = TestCluster.new
      begin
        cluster.formats = 1..1
        old = cluster.add
        cluster.settle
        cluster.formats = Format::ALL
        cluster.add
        cluster.settle
        gated = ->(name : String) do
          settings = cluster.settings
          settings.classes = methods_only
          Tremula::Server.new(port: 0, storage: Tremula::Storage::ObjectStorage.new(cluster.store), settings: settings, node_name: name, workers: 2)
        end
        expect_raises(FormatError, /need format 2, but the cluster uses format 1.*run `upgrade`/) { gated.call("c") }
        cluster.manifest.plugins.should be_empty
        client = cluster.client(cluster.servers[1])
        client.set("orders.1.x", 1_i64)

        # A node that is down could come back.
        cluster.client(cluster.servers[1]).cluster_upgrade["format"].should eq 1
        old.close
        cluster.settle
        client.cluster_upgrade["format"].should eq 2
        third = gated.call("c")
        cluster.servers << third
        spawn third.start
        cluster.settle
        eventually { cluster.manifest.plugins.map(&.name) == methods_only.plugins.map(&.name) }
        # Also where the node had been started without it.
        eventually { cluster.alive.all? { |server| cluster.node(server).slots.all?(&.gates.size.==(1)) } }
        cluster.alive.each do |server|
          expect_raises(Tremula::ClientError, "methods-only") { cluster.client(server).set("orders.1.x", 2_i64) }
        end
        cluster.check_copies
      ensure
        cluster.close
      end
    end

    it "stops a node that no longer understands it, without changing anything" do
      with_cluster(2) do |cluster|
        cluster.client(cluster.servers[0]).set("k", 1_i64, consistency: "durable")
        cluster.settle
        storage = Tremula::Storage::ObjectStorage.new(cluster.store)
        # What no node of this version would do.
        eventually do
          newer = cluster.manifest
          newer.epoch += 1
          raw = Codec.decode_value(newer.encode).as(ValueMap)
          raw["format"] = 9_i64
          storage.create(Tremula::Cluster::Control.name(newer.epoch), Codec.encode_value(raw), format: 9)
        end
        eventually { cluster.servers.all?(&.closed?) }
        cluster.servers.each { |server| server.failure.not_nil!.message.not_nil!.should match /format 9.*newer version/ }
        sleep 200.milliseconds
        # Nothing comes after it.
        last = cluster.store.list("manifest/").max
        bytes = cluster.store.get(last)
        IO::ByteFormat::BigEndian.decode(UInt16, bytes[4, 2]).should eq 9
      end
    end

    it "can't change while a backup is made" do
      store = UpgradingStore.new
      source = Tremula::Storage::ObjectStorage.new(store)
      publish = ->(format : Int32, epoch : Int64) do
        next_one = manifest(format)
        next_one.epoch = epoch
        source.create(Tremula::Cluster::Control.name(epoch), next_one.encode, format: format)
        nil
      end
      publish.call(1, 1_i64)
      store.upgrade = -> { publish.call(2, 2_i64) }
      target = Tremula::Storage::ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
      expect_raises(ArgumentError, "Start the backup again") { Tremula::Storage::Backup.new(target).create(source) }
      target.list("backup/").none?(&.ends_with?("/index")).should be_true
    end
  end
end
