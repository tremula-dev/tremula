require "file_utils"
require "./cluster_helper"
require "../src/tremula/backup_command"

private alias Objects = Tremula::Objects
private alias Backup = Tremula::Storage::Backup
private alias ObjectStorage = Tremula::Storage::ObjectStorage
private alias Command = Tremula::BackupCommand

private ORDER  = "orders.*=#{__DIR__}/../examples/objects/order/order.wasm"
private SALE   = "sales.*=#{__DIR__}/../examples/objects/flash-sale/flash_sale.wasm"
private LIMITS = Objects::Limits.new(time: 1.second)

private def classes(*specs : String) : Objects::Classes
  Objects::Classes.new.tap { |all| specs.each { |spec| all.add(spec, LIMITS) } }
end

private def order(total : Int64 = 20_i64) : Tremula::Value
  Tremula::ValueHelpers.coerce({"customer" => "ann", "state" => "new", "total" => total, "lines" => {"a" => {"sku" => "s", "count" => 2, "price" => 10}}})
end

# Runs a node until the block returns.
private def with_node(storage : ObjectStorage, classes : Objects::Classes = Objects::Classes::NONE, &)
  settings = Tremula::Cluster::Settings.new
  settings.slots = 16
  settings.poll_interval = 50.milliseconds
  settings.write_consistency = "eventual"
  settings.depth_rules = {"orders" => 2, "sales" => 2}
  settings.classes = classes
  server = Tremula::Server.new(port: 0, storage: storage, settings: settings, workers: 2)
  spawn server.start
  begin
    eventually { server.cluster.not_nil!.ready? }
    client = Tremula::Client.new("127.0.0.1", server.port.not_nil!)
    yield client
    client.close
  ensure
    server.close
  end
end

# A directory with a backup that has 40 orders of which 5 are wrong.
private def with_backup(gates : Objects::Classes = Objects::Classes::NONE, & : String, Proc(Array(String), {Int32, String}) ->) : Nil
  directory = File.tempname("tremula", "restore")
  Dir.mkdir(directory)
  begin
    with_node(ObjectStorage.open("file://#{directory}/store"), gates) do |client|
      40.times { |i| client.set("orders.o#{i}", order(gates.empty? && i % 8 == 0 ? 21_i64 : 20_i64)) }
      client.set("others.o1", 1_i64)
    end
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
    with_backup do |directory, restore|
      status, output = restore.call(["--object-class=#{ORDER}", "--object-time=1000"])
      status.should eq 0
      output.should contain "into 16 slots"
      output.lines.count(&.matches?(/^  orders\.o\d+: REFUSED .*total.*\(gate order\)$/)).should eq 5
      output.lines.last.should eq "gates checked=40 refused=5 failed=0 complete=true"
      Tremula::Cluster::Control.latest(ObjectStorage.open("file://#{directory}/new1")).not_nil!.format.should eq 2

      # The same as from the cluster itself.
      with_node(ObjectStorage.open("file://#{directory}/new1"), classes(ORDER)) do |client|
        40.times { |i| client.get("orders.o#{i}").should eq order(i % 8 == 0 ? 21_i64 : 20_i64) }
        client.get("others.o1").should eq 1
        found = client.call("gate.check").as(Hash(String, Tremula::Value))
        {found["checked"], found["refused"], found["failed"]}.should eq({40, 5, 0})
        expect_raises(Tremula::ClientError, "REFUSED") { client.set("orders.o1.total", 1_i64) }
      end

      # For scripts, with only a few of them, and into other slots.
      status, output = restore.call(["--object-class=#{ORDER}", "--object-time=1000", "--strict", "--examples=2", "--slots=7"])
      status.should eq Command::PROBLEMS
      output.lines.size.should eq 5
      output.lines[-2].should eq "  and 3 more"
      output.lines[-1].should eq "gates checked=40 refused=5 failed=0 complete=true"
      with_node(ObjectStorage.open("file://#{directory}/new2")) { |client| client.get("orders.o8.total").should eq 21 }

      # It can also only be tried.
      status, output = restore.call(["--object-class=#{ORDER},mode=report", "--object-time=1000", "--strict"])
      {status, output.lines[-1]}.should eq({Command::PROBLEMS, "gates checked=40 refused=5 failed=0 complete=true"})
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

  it "knows which gates there were" do
    with_backup(classes(ORDER)) do |directory, restore|
      # They are the same, and everything is fine.
      status, output = restore.call(["--object-class=#{ORDER}", "--object-time=1000", "--strict"])
      {status, output.lines[-1]}.should eq({0, "gates checked=40 refused=0 failed=0 complete=true"})

      # Nobody has said what they are.
      status, output = restore.call(["--strict", "--examples=1"])
      status.should eq Command::PROBLEMS
      output.should contain "Gate order of orders.* wasn't given"
      output.should contain "NOGATE"
      output.lines[-1].should eq "gates checked=40 refused=0 failed=40 complete=true"
      # So nobody can change them without it.
      with_node(ObjectStorage.open("file://#{directory}/new2")) do |client|
        client.get("orders.o1").should eq order
        expect_raises(Tremula::ClientError, "NOGATE") { client.set("orders.o1.note", "x") }
      end

      status, output = restore.call(["--strict", "--drop-gate=orders.*=order"])
      {status, output.lines.size}.should eq({0, 1})
      with_node(ObjectStorage.open("file://#{directory}/new3")) { |client| client.set("orders.o1.total", 1_i64) }
    end
  end

  it "takes gates from the configuration of the server, and writes nothing if they are no good" do
    with_backup do |directory, restore|
      File.write("#{directory}/server.yml", "port: 7000\nobject_classes: [\"#{ORDER}\"]\nobject_time_ms: 1000\n")
      restore.call(["--config=#{directory}/server.yml"])[1].lines[-1].should eq "gates checked=40 refused=5 failed=0 complete=true"
      expect_raises(ArgumentError) { restore.call(["--object-class=orders.*=#{directory}/missing.wasm"]) }
      Dir.exists?("#{directory}/new2").should be_false
    end
  end

  it "tells about objects that no gate can see all of" do
    with_backup do |_, restore|
      status, output = restore.call(["--object-class=#{ORDER}", "--strict", "--shard-depth=orders=3", "--examples=1"])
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
      Backup.new(target).restore(info, into, slots, classes: classes(SALE)).format.should eq 2
      with_node(into, classes(SALE)) do |client|
        eventually { client.get("sales.s1.stock") == 10 }
      end
    end
  end
end
