require "file_utils"
require "./cluster_helper"
require "../src/tremula/backup_command"

private alias Objects = Tremula::Objects
private alias Backup = Tremula::Storage::Backup
private alias ObjectStorage = Tremula::Storage::ObjectStorage
private alias Command = Tremula::BackupCommand

private ORDER  = "orders.*=#{__DIR__}/../examples/objects/order/order.wasm"
private SALE   = "sales.*=#{__DIR__}/../examples/objects/flash-sale/flash_sale.wasm"
private LIMITS = Objects::Limits.new

private def classes(*specs : String) : Objects::Classes
  Objects::Classes.new.tap { |all| specs.each { |spec| all.add(spec, LIMITS) } }
end

private def order(total : Int64 = 20_i64) : Tremula::Value
  Tremula::ValueHelpers.coerce({"customer" => "ann", "state" => "new", "total" => total, "lines" => {"a" => {"sku" => "s", "count" => 2, "price" => 10}}})
end

# Runs a node until the block returns.
private def with_node(storage : ObjectStorage, classes : Objects::Classes = Objects::Classes::NONE, ready : Bool = true, &)
  settings = Tremula::Cluster::Settings.new
  settings.slots = 16
  settings.poll_interval = 50.milliseconds
  settings.write_consistency = "eventual"
  settings.depth_rules = {"orders" => 2, "sales" => 2}
  settings.classes = classes
  server = Tremula::Server.new(port: 0, node_name: "n", storage: storage, settings: settings, workers: 2)
  spawn server.start
  begin
    eventually { ready ? server.cluster.not_nil!.ready? : !server.port.nil? }
    client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
    yield client
    client.close
  ensure
    server.close
  end
end

# A directory with a backup that has 40 orders, of which 5 are wrong unless there were `gates` from the start.
# `later` are attached after that.
private def with_backup(gates : Objects::Classes = Objects::Classes::NONE, later : Objects::Classes? = nil, & : String, Proc(Array(String), {Int32, String}) ->) : Nil
  directory = File.tempname("tremula", "restore")
  Dir.mkdir(directory)
  begin
    with_node(ObjectStorage.open("file://#{directory}/store"), gates) do |client|
      40.times { |i| client.set("orders.o#{i}", order(gates.empty? && i % 8 == 0 ? 21_i64 : 20_i64)) }
      client.set("others.o1", 1_i64)
      client.cluster_upgrade if later
    end
    later.try { |classes| with_node(ObjectStorage.open("file://#{directory}/store"), classes) { } }
    Command.run("backup", ["--store=file://#{directory}/store", "--to=file://#{directory}/backups"], IO::Memory.new).should eq 0
    number = 0
    restore = ->(more : Array(String)) do
      output = IO::Memory.new
      number += 1
      status = Command.run("restore", ["--from=file://#{directory}/backups", "--store=file://#{directory}/new#{number}"] + more, output)
      {status, output.to_s}
    end
    yield directory, restore
  ensure
    FileUtils.rm_rf(directory)
  end
end

describe "Restoring a backup with gates" do
  it "always restores everything, and tells what gates would have refused" do
    with_backup(later: classes(ORDER)) do |directory, restore|
      status, output = restore.call(Array(String).new)
      status.should eq 0
      output.should contain "into 16 slots"
      output.lines.count(&.matches?(/^  orders\.o\d+: REFUSED .*total.*\(gate order\)$/)).should eq 5
      output.lines.last.should eq "gates checked=40 refused=5 failed=0 complete=true"
      Tremula::Cluster::Control.latest(ObjectStorage.open("file://#{directory}/new1")).not_nil!.format.should eq 2

      # The same as from the cluster itself. Its nodes need no options for that.
      with_node(ObjectStorage.open("file://#{directory}/new1")) do |client|
        40.times { |i| client.get("orders.o#{i}").should eq order(i % 8 == 0 ? 21_i64 : 20_i64) }
        client.get("others.o1").should eq 1
        found = client.call("gate.check").as(Hash(String, Tremula::Value))
        {found["checked"], found["refused"], found["failed"]}.should eq({40, 5, 0})
        expect_raises(Tremula::ClientError, "REFUSED") { client.set("orders.o1.total", 1_i64) }
      end

      # For scripts, with only a few of them, and into other slots.
      status, output = restore.call(["--strict", "--examples=2", "--slots=7"])
      status.should eq Command::PROBLEMS
      output.lines.size.should eq 5
      output.lines[-2].should eq "  and 3 more"
      output.lines[-1].should eq "gates checked=40 refused=5 failed=0 complete=true"
      with_node(ObjectStorage.open("file://#{directory}/new2")) { |client| client.get("orders.o8.total").should eq 21 }
    end
  end

  it "checks nothing if there are no gates, and stays in the format of the backup" do
    with_backup do |directory, restore|
      restore.call(["--strict"]).tap { |status, output| {status, output.lines.size}.should eq({0, 1}) }
      Tremula::Cluster::Control.latest(ObjectStorage.open("file://#{directory}/new1")).not_nil!.format.should eq 1
      restore.call(["--newest-format"])
      Tremula::Cluster::Control.latest(ObjectStorage.open("file://#{directory}/new2")).not_nil!.format.should eq Tremula::Storage::Format::CURRENT
    end
  end

  it "notices if a component is missing or damaged" do
    with_backup(classes(ORDER)) do |directory, restore|
      status, output = restore.call(["--strict"])
      {status, output.lines[-1]}.should eq({0, "gates checked=40 refused=0 failed=0 complete=true"})

      File.write(Dir.glob("#{directory}/backups/backup/*/plugins/*").first, "something else")
      expect_raises(Tremula::Storage::DamagedError) { Command.run("backup", ["--to=file://#{directory}/backups", "--verify=latest"], IO::Memory.new) }
      status, output = restore.call(["--strict", "--examples=1"])
      status.should eq Command::PROBLEMS
      output.should match /Gate order of orders\.\* can't be asked: .*no component/
      output.should contain "NOGATE"
      output.lines[-1].should eq "gates checked=40 refused=0 failed=40 complete=true"
      # So nobody can change them without it. This is the only node, so it has the data nevertheless.
      storage = ObjectStorage.open("file://#{directory}/new2")
      with_node(storage, ready: false) do |client|
        eventually { (client.get("orders.o1") rescue nil) == order }
        expect_raises(Tremula::ClientError, "NOGATE") { client.set("orders.o1.note", "x") }
      end
      # It is enough to put it back.
      Tremula::Storage::PluginStore.new(storage).put(File.read(ORDER.partition('=')[2]).to_slice)
      with_node(storage) { |client| client.set("orders.o1.note", "x") }

      # A backup isn't made without it, unless somebody wants that.
      File.delete(Dir.glob("#{directory}/store/plugins/*").first)
      again = ["--store=file://#{directory}/store", "--to=file://#{directory}/backups", "--name=again"]
      expect_raises(Tremula::Storage::DamagedError, "plugin") { Command.run("backup", again.dup, IO::Memory.new) }
      Command.run("backup", again + ["--skip-damaged"], IO::Memory.new).should eq 0
    end
  end

  it "tells about objects that no gate can see all of" do
    with_backup(classes(ORDER)) do |_, restore|
      status, output = restore.call(["--strict", "--shard-depth=orders=3", "--examples=1"])
      status.should eq Command::PROBLEMS
      output.should contain "above the ownership roots"
      output.lines[-1].should match /^gates checked=\d+ refused=0 failed=\d+ complete=true$/
    end
  end

  it "keeps what has expired for the class that has to deal with it" do
    source, target = ObjectStorage.new(ObjectStore::MemoryObjectStore.new), ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
    with_node(source, classes(SALE)) do |client|
      client.call_method("sales.s1.open", {"stock" => 10})
      client.call_method("sales.s1.reserve", {"hold" => "h1", "quantity" => 4, "ttl_ms" => 300})
      client.get("sales.s1.stock").should eq 6
      client.save
    end
    info = Backup.new(target).create(source)
    sleep 400.milliseconds
    {nil, 5}.each do |slots|
      into = ObjectStorage.new(ObjectStore::MemoryObjectStore.new)
      Backup.new(target).restore(info, into, slots).format.should eq 2
      with_node(into) do |client|
        eventually { client.get("sales.s1.stock") == 10 }
      end
    end
  end
end
