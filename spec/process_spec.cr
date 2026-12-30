require "file_utils"
require "http/client"
require "./cluster_helper"

# Runs the actual program, because signals, sudden deaths, and command line options don't
# show in a single process.
private class Program
  class_getter path : String do
    ENV["TREMULA_BIN"]?.try { |path| File.expand_path(path) } || File.tempname("tremula", "bin").tap do |path|
      arguments = ["build", "-Dexecution_context", File.join(__DIR__, "../src/cli.cr"), "-o", path]
      arguments << "--link-flags=-fuse-ld=ld" if {{ flag?(:darwin) }}
      output = IO::Memory.new
      Process.run("crystal", arguments, output: output, error: output).success?.should be_true, output.to_s
      at_exit { File.delete?(path) }
    end
  end

  getter port : Int32
  getter directory : String
  @process : Process

  # The system must not give the port to a connection before the program listens there. It takes
  # those from higher numbers.
  def self.free_port : Int32
    loop do
      port = rand(10_000..30_000)
      TCPServer.new("127.0.0.1", port).close
      return port
    rescue Socket::BindError
    end
  end

  def self.run(arguments : Array(String)) : {Process::Status, String}
    output = IO::Memory.new
    status = Process.run(path, arguments, output: output, error: output)
    {status, output.to_s}
  end

  def initialize(arguments : Array(String) = [] of String, @directory : String = Dir.tempdir, output : Process::Stdio = Process::Redirect::Close)
    @port = Program.free_port
    @process = Process.new(Program.path, ["--port=#{@port}", "--workers=2"] + arguments, chdir: @directory, output: output, error: output)
  end

  def client : Tremula::Client
    client : Tremula::Client? = nil
    eventually(10.seconds) do
      client = Tremula::Client.new("127.0.0.1", @port)
      true
    rescue IO::Error
      false
    end
    client.not_nil!
  end

  def terminate : Process::Status
    @process.terminate
    @process.wait
  end

  def reload : Nil
    @process.signal(:hup)
  end

  # Runs commands with `tremula shell`. Returns whether they worked, and what they printed.
  def shell(token : String, *commands : String) : {Bool, String}
    output = IO::Memory.new
    arguments = ["shell", "--port=#{@port}"] + commands.map { |command| "--execute=#{command}" }.to_a
    status = Process.run(Program.path, arguments, env: {"TREMULA_TOKEN" => token}, output: output, error: output)
    {status.success?, output.to_s}
  end

  # Freezes the process, as if its machine had stopped, but might come back.
  def freeze(&) : Nil
    @process.signal(:stop)
    begin
      yield
    ensure
      @process.signal(:cont)
    end
  end

  def kill : Nil
    @process.terminate(graceful: false)
    @process.wait
  end

  def close : Nil
    kill unless @process.terminated?
  end
end

private def with_programs(&)
  directory = File.tempname("tremula", "process")
  Dir.mkdir(directory)
  programs = Array(Program).new
  start = ->(more : Array(String)) do
    program = Program.new(["--store=file://#{directory}", "--slots=32", "--lease-ttl=1000", "--flush-interval=50"] + more, directory)
    programs << program
    program
  end
  begin
    yield start
  ensure
    programs.each(&.close)
    FileUtils.rm_rf(directory)
  end
end

private def in_sync?(client : Tremula::Client, nodes : Int32) : Bool
  topology = client.cluster_topology
  topology["nodes"].as(Hash(String, Tremula::Value)).size == nodes &&
    topology["slots"].as(Array(Tremula::Value)).all? do |slot|
      slot = slot.as(Hash(String, Tremula::Value))
      !slot["primary"].nil? && slot["in_sync"].as(Array(Tremula::Value)).size == Math.min(nodes, 2) - 1
    end
end

describe "The program" do
  it "works on its own, without storing anything" do
    program = Program.new
    begin
      client = program.client
      client.set("a", 1_i64).should be_true
      expect_raises(Tremula::ClientError) { client.save }
      client.close
      program.terminate.success?.should be_true
    ensure
      program.close
    end
  end

  it "survives kill -9 of a node, and gives everything back after all of them stopped" do
    with_programs do |start|
      nodes = Array.new(3) { start.call([] of String) }
      clients = nodes.map(&.client)
      eventually(20.seconds) { in_sync?(clients[0], 3) }
      200.times { |i| clients[i % 3].set("k#{i}", i.to_i64, consistency: "replicated") }

      nodes[1].kill
      # Requests wait for the new primaries.
      200.times { |i| clients[0].get("k#{i}", consistency: "primary").should eq i.to_i64 }
      eventually(20.seconds) { in_sync?(clients[2], 2) }
      200.times { |i| clients[2].incr("k#{i}", 1000_i64).should eq i + 1000 }

      # An orderly stop stores what is only in memory.
      nodes[0].terminate.success?.should be_true
      nodes[2].terminate.success?.should be_true
      client = start.call([] of String).client
      200.times { |i| client.get("k#{i}", consistency: "primary").should eq i + 1000 }
      clients.each(&.close)
      client.close
    end
  end

  {false, true}.each do |sync|
    it "loses nothing if all nodes are killed at once and have journals (sync: #{sync})" do
      journals = File.tempname("tremula", "journals")
      with_programs do |start|
        # The object store gets nothing on its own.
        options = ->(i : Int32) { ["--flush-interval=3600000", "--journal=#{journals}/#{i}"] + (sync ? ["--journal-sync"] : [] of String) }
        nodes = Array.new(3) { |i| start.call(options.call(i)) }
        clients = nodes.map(&.client)
        eventually(20.seconds) { in_sync?(clients[0], 3) }
        200.times { |i| clients[i % 3].incr("k#{i}", i.to_i64, consistency: "replicated") }
        nodes.each(&.kill)
        clients.each(&.close)

        nodes = Array.new(3) { |i| start.call(options.call(i)) }
        client = nodes[0].client
        # It waits for those that have the rest in their journals, rather than giving wrong answers.
        200.times do |i|
          value : Tremula::Value = nil
          eventually(20.seconds) do
            value = client.get("k#{i}", consistency: "primary")
            true
          rescue Tremula::ClientError
            false
          end
          value.should eq i
        end
        eventually(20.seconds) { in_sync?(client, 3) }
        client.close
        nodes.each do |node|
          began = Time.instant
          node.terminate.success?.should be_true
          (Time.instant - began).should be < 4.seconds
        end
        Dir.glob("#{journals}/*/*.log").should be_empty
      end
    ensure
      FileUtils.rm_rf(journals) if journals
    end
  end

  it "keeps a journal unless it is told not to" do
    with_programs do |start|
      program = start.call([] of String)
      other = start.call(["--no-journal"])
      eventually { !Dir.glob("#{program.directory}/tremula-journal/#{program.port}/*.log").empty? }
      client = program.client
      client.set("a", 1_i64, consistency: "eventual").should be_true
      # With the answer, it is safe from that.
      program.kill
      client.close
      other.client.close
      Dir.children("#{program.directory}/tremula-journal").should eq [program.port.to_s]
      again = start.call(["--journal=tremula-journal/#{program.port}"]).client
      value : Tremula::Value = nil
      eventually(20.seconds) do
        value = again.get("a", consistency: "primary")
        value == 1
      rescue Tremula::ClientError
        false
      end
      again.close
    end
  end

  it "can be stopped while it still waits to join a cluster" do
    with_programs do |start|
      nodes = Array.new(3) { start.call(["--lease-ttl=30000", "--no-journal"]) }
      client = nodes[0].client
      eventually(20.seconds) { in_sync?(client, 3) }
      client.close
      nodes.each(&.kill)
      # Without journals, only the leases tell that these are gone.
      node = start.call([] of String)
      sleep 500.milliseconds
      node.terminate.success?.should be_true
    end
  end

  it "goes on without a frozen node, which must not take writes once it is back" do
    with_programs do |start|
      nodes = Array.new(3) { start.call(["--lease-ttl=4000"]) }
      clients = nodes.map(&.client)
      eventually(20.seconds) { in_sync?(clients[0], 3) }
      60.times { |i| clients[0].set("k#{i}", 1_i64, consistency: "replicated") }
      nodes[1].freeze do
        began = Time.instant
        {clients[0], clients[2]}.each do |client|
          done = Channel(Tremula::Value | Exception).new
          60.times do |i|
            spawn do
              done.send(client.get("k#{i}"))
            rescue ex
              done.send(ex)
            end
          end
          60.times { done.receive.should eq 1_i64 }
          client.children.size.should eq 60
        end
        (Time.instant - began).should be < 10.seconds

        60.times do |i|
          clients[0].incr("k#{i}").should eq 2
        end
      end
      60.times { |i| clients[1].incr("k#{i}").should eq 3 }
      60.times { |i| clients[0].get("k#{i}", consistency: "primary").should eq 3_i64 }
      clients.each(&.close)
    end
  end

  it "moves its slots to others before it stops, if asked to" do
    with_programs do |start|
      first = start.call(["--drain-on-shutdown", "--node-name=first"])
      client = first.client
      50.times { |i| client.set("k#{i}", i.to_i64) }
      other = start.call(["--node-name=other"]).client
      eventually(20.seconds) { in_sync?(client, 2) }
      first.terminate.success?.should be_true
      50.times { |i| other.get("k#{i}", consistency: "primary").should eq i.to_i64 }
      nodes = other.cluster_topology["nodes"].as(Hash(String, Tremula::Value))
      nodes.map { |_, node| node.as(Hash(String, Tremula::Value))["name"] }.should eq ["other"]
      other.close
      client.close
    end
  end

  it "warns if everybody can connect, and nobody has to authenticate" do
    [
      {["--host=0.0.0.0", "--allow-unauthenticated"], true},
      {["--host=0.0.0.0", "--acl=secret:app:*=rw"], false},
      {["--host=127.0.0.1"], false},
    ].each do |arguments, warns|
      output = IO::Memory.new
      program = Program.new(arguments, output: output)
      begin
        program.client.close
        program.terminate.success?.should be_true
      ensure
        program.close
      end
      output.to_s.includes?("can read and write everything").should eq warns
    end
  end

  it "stops all nodes at once, though nobody can take their slots" do
    directory = File.tempname("tremula", "drain")
    Dir.mkdir(directory)
    programs = Array.new(3) { Program.new(["--store=file://#{directory}/store", "--drain-on-shutdown"], directory) }
    begin
      client = programs[0].client
      eventually(10.seconds) { client.cluster_topology["nodes"].as(Hash(String, Tremula::Value)).size == 3 }
      client.set("k", 1_i64)
      client.close
      done = Channel(Bool).new
      programs.each { |program| spawn { done.send(program.terminate.success?) } }
      3.times do
        select
        when worked = done.receive then worked.should be_true
        when timeout(10.seconds) then fail("A node doesn't stop")
        end
      end
    ensure
      programs.each(&.close)
      FileUtils.rm_rf(directory)
    end
  end

  it "stops cleanly on SIGTERM with --drain-on-shutdown even if the store is gone" do
    directory = File.tempname("tremula", "drain-nostore")
    Dir.mkdir(directory)
    program = Program.new(["--store=file://#{directory}/store", "--drain-on-shutdown"], directory)
    begin
      client = program.client
      client.set("k", 1_i64)
      client.close
      FileUtils.rm_rf(File.join(directory, "store"))
      done = Channel(Bool).new(1)
      spawn { done.send(program.terminate.success?) }
      select
      when worked = done.receive then worked.should be_true
      when timeout(10.seconds) then fail("Node hung on SIGTERM when store disappeared")
      end
    ensure
      program.close
      FileUtils.rm_rf(directory)
    end
  end

  it "reads tokens again after SIGHUP" do
    file = File.tempname("tremula", "tokens")
    File.write(file, "one:app:*=rw")
    program = Program.new(["--acl-file=#{file}"])
    begin
      program.client.close
      program.shell("one", "set k 1", "get k").should eq({true, "true\n1\n"})
      File.write(file, "two:app:*=rw")
      program.reload
      eventually { program.shell("two", "get k")[0] }
      worked, output = program.shell("one", "get k")
      worked.should be_false
      output.should contain "NOAUTH"
    ensure
      program.close
      File.delete?(file)
    end
  end

  it "restores a backup that was made while it ran" do
    directory = File.tempname("tremula", "restore")
    Dir.mkdir(directory)
    programs = Array(Program).new
    begin
      programs << Program.new(["--store=file://#{directory}/one"], directory)
      client = programs[0].client
      client.set("k", "before")
      status, output = Program.run(["backup", "--store=file://#{directory}/one", "--to=file://#{directory}/backups"])
      {status.success?, output.lines.size}.should eq({true, 1})
      client.set("k", "after")
      client.close
      Program.run(["restore", "--from=file://#{directory}/backups", "--store=file://#{directory}/two", "--slots=16"])[0].success?.should be_true
      programs << Program.new(["--store=file://#{directory}/two"], directory)
      client = programs[1].client
      client.get("k", consistency: "primary").should eq "before"
      client.cluster_topology["slot_count"].should eq 16
      client.close
    ensure
      programs.each(&.close)
      FileUtils.rm_rf(directory)
    end
  end

  it "explains mistakes in its options" do
    {
      ["--store=nonsense"]                                  => "Expected a store URI",
      ["--slots=0", "--store=mem://x"]                      => "slots must be from 1",
      ["--write-consistency=maybe"]                         => "write-consistency must be",
      ["--eviction=random"]                                 => "Unknown eviction policy",
      ["--shard-depth=sessions"]                            => "Invalid --shard-depth",
      ["--config=/nonexistent/file.yml"]                    => "nonexistent",
      ["--snapshot=x"]                                      => "Invalid option",
      ["--tls-cert=x"]                                      => "--tls-key",
      ["--acl-file=/nonexistent/tokens"]                    => "nonexistent",
      ["--acl=s3cret"]                                      => "Invalid ACL",
      ["--peer-secret-file=x"]                              => "needs a store",
      ["--max-request-bytes=1"]                             => "max-request-bytes must be from",
      ["backup"]                                            => "--to is missing",
      ["backup", "--to=mem://x", "--store=mem://y"]         => "no cluster in mem://y",
      ["restore", "--from=mem://x", "--store=mem://y"]      => "There is no backup",
      ["shell", "--port=1", "-e", "ping"]                   => "onnect",
      ["--journal=/tmp/x"]                                  => "journal needs a store",
      ["--journal-sync"]                                    => "journal-sync needs a journal",
      ["--store=mem://x", "--no-journal", "--journal-sync"] => "journal-sync needs a journal",
      ["--recovery-wait=-1"]                                => "recovery-wait must be from 0",
      ["--store=mem://x", "--journal=/dev/null/x"]          => "/dev/null",
      ["--host=0.0.0.0", "--port=0"]                        => "--allow-unauthenticated",
    }.each do |arguments, message|
      status, output = Program.run(arguments)
      status.success?.should be_false
      output.should contain(message)
      output.lines.size.should eq 1
    end
  end

  it "runs quoted JSON, spaced filter queries, and expire in tremula shell" do
    directory = File.tempname("tremula", "shell")
    Dir.mkdir(directory)
    server = Program.new([] of String, directory)
    begin
      server.client.close
      status, output = Program.run([
        "shell", "-h", "127.0.0.1", "-p", server.port.to_s,
        "-e", %(set sessions.s1 '{"user":{"name":"Ada"},"views":0,"cart":[{"sku":"book-1","qty":1},{"sku":"pen-9","qty":3}]}'),
        "-e", "incr sessions.s1.views",
        "-e", "get sessions.s1.cart[?(@.qty > 1)].sku",
        "-e", "exists sessions.s1.user.name",
        "-e", "type sessions.s1.cart",
        "-e", "expire sessions.s1 60000 idle",
        "-e", "pttl sessions.s1.views",
      ])
      status.success?.should be_true
      lines = output.lines
      lines[0].should eq "true"
      lines[1].should eq "1"
      lines[2].should eq %(["pen-9"])
      lines[3].should eq "true"
      lines[4].should eq "list"
      lines[5].should eq "true"
      lines[6].to_i64.should be > 0_i64
    ensure
      server.close
      FileUtils.rm_rf(directory)
    end
  end
end
