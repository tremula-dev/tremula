require "file_utils"
require "./cluster_helper"

private alias Fields = Hash(String, Tremula::Value)

# The last version without objects and gates.
private OLD_REVISION = "1ba1248"

# Real nodes of this version and of an older one, in the same cluster. The older program is built from the
# history of the repository, unless `TREMULA_OLD_BIN` is the path of one.
private class Program
  ROOT = File.expand_path("..", __DIR__)

  class_getter new_one : String do
    ENV["TREMULA_BIN"]?.try { |path| File.expand_path(path) } || build(ROOT)
  end

  class_getter old_one : String do
    ENV["TREMULA_OLD_BIN"]?.try { |path| File.expand_path(path) } || build_old
  end

  # Whether there is one, or the history to build it from.
  def self.old_one? : Bool
    ENV.has_key?("TREMULA_OLD_BIN") || Process.run("git", ["cat-file", "-e", "#{OLD_REVISION}^{commit}"], chdir: ROOT).success?
  end

  class_getter built = Array(String).new

  private def self.build_old : String
    source = File.tempname("tremula", "old")
    Dir.mkdir_p(source)
    begin
      Process.run("sh", ["-c", "git archive #{OLD_REVISION} src shard.yml | tar -x -C \"$0\"", source], chdir: ROOT).success? || raise "Can't get #{OLD_REVISION}"
      File.symlink(File.join(ROOT, "lib"), File.join(source, "lib"))
      build(source)
    ensure
      FileUtils.rm_rf(source)
    end
  end

  private def self.build(directory : String) : String
    path = File.tempname("tremula", "bin")
    arguments = ["build", "-Dexecution_context", "src/cli.cr", "-o", path]
    arguments << "--link-flags=-fuse-ld=ld" if {{ flag?(:darwin) }}
    output = IO::Memory.new
    Process.run("crystal", arguments, chdir: directory, output: output, error: output).success? || raise output.to_s
    built << path
    path
  end

  def self.free_port : Int32
    loop do
      port = rand(10_000..30_000)
      TCPServer.new("127.0.0.1", port).close
      return port
    rescue Socket::BindError
    end
  end

  GATE = ["--object-class=orders.*=#{ROOT}/examples/objects/order/order.wasm"]

  getter port : Int32 = Program.free_port
  getter? old = true
  @process : Process?

  def initialize(@directory : String)
  end

  private def arguments(more : Array(String)) : Array(String)
    ["--port=#{@port}", "--workers=2", "--store=file://#{@directory}/store", "--slots=16", "--lease-ttl=1000", "--flush-interval=20", "--shard-depth=orders=2"] + more
  end

  # The journal goes with the port, so this is the same node again.
  def start(@old : Bool, more : Array(String) = [] of String) : Nil
    log = File.open("#{@directory}/#{@port}.log", "a")
    @process = Process.new(old? ? Program.old_one : Program.new_one, arguments(more), chdir: @directory, output: log, error: log)
    log.close
  end

  # For a start that has to fail. Returns what is printed.
  def refused(old : Bool, more : Array(String) = [] of String) : String
    output = IO::Memory.new
    process = Process.new(old ? Program.old_one : Program.new_one, arguments(more), chdir: @directory, output: output, error: output)
    done = Channel(Process::Status).new(1)
    spawn { done.send(process.wait) }
    select
    when status = done.receive
      status.exit_code.should eq 1
    when timeout(15.seconds)
      process.terminate(graceful: false)
      fail("It should not have started: #{output}")
    end
    output.to_s
  end

  def kill : Nil
    finish(false)
  end

  def stop : Nil
    finish(true)
  end

  private def finish(graceful : Bool) : Nil
    process = @process || return
    @process = nil
    process.terminate(graceful: graceful)
    process.wait
  end

  def freeze(& : ->) : Nil
    process = @process.not_nil!
    process.signal(:stop)
    yield
  ensure
    process.try(&.signal(:cont))
  end

  def client : Tremula::Client
    client : Tremula::Client? = nil
    eventually(20.seconds) do
      client = Tremula::Client.new("127.0.0.1", @port)
      true
    rescue IO::Error
      false
    end
    client.not_nil!
  end
end

private def with_programs(count : Int32, & : Array(Program), String ->) : Nil
  directory = File.tempname("tremula", "mixed")
  Dir.mkdir_p("#{directory}/store")
  programs = Array.new(count) { Program.new(directory) }
  passed = false
  begin
    yield programs, directory
    passed = true
  ensure
    programs.each(&.kill)
    passed ? FileUtils.rm_rf(directory) : puts("See #{directory}")
  end
end

private def in_sync?(program : Program, nodes : Int32) : Bool
  topology = program.client.cluster_topology
  topology["nodes"].as(Fields).size == nodes && topology["slots"].as(Array(Tremula::Value)).all? do |slot|
    slot = slot.as(Fields)
    !slot["primary"].nil? && slot["in_sync"].as(Array(Tremula::Value)).size == Math.min(nodes - 1, 1)
  end
rescue IO::Error | Tremula::ClientError
  false
end

private def settle(programs : Array(Program)) : Nil
  programs.each { |program| eventually(40.seconds) { in_sync?(program, programs.size) } }
end

# The formats of all that is in the object store.
private def stored_formats(directory : String) : Set(Int32)
  Dir.glob("#{directory}/store/**/*").compact_map do |path|
    next unless File.file?(path)
    File.open(path) do |file|
      head = Bytes.new(6)
      IO::ByteFormat::BigEndian.decode(UInt16, head[4, 2]).to_i32 if file.read_fully?(head)
    end
  rescue File::NotFoundError
    # Garbage that has just been collected.
  end.to_set
end

# One of everything.
private def fill(client : Tremula::Client, base : String) : Nil
  client.set("#{base}.map", {"n" => 1_i64, "f" => 1.5, "s" => "text", "b" => true})
  client.set("#{base}.short", "x", ttl_ms: 3_600_000_i64)
  client.call("list.push", "#{base}.list", [1_i64, "two"] of Tremula::Value)
  client.set_add("#{base}.set", ["a", "b"] of Tremula::Value)
  client.zset_add("#{base}.rank", "p1", 99.5)
  client.stream_add("#{base}.stream", "hello")
  client.stream_group_create("#{base}.stream", "g", "0-0")
  client.bit_set("#{base}.bits", 9_i64, 1_i64)
  client.incr("#{base}.count", 41_i64)
  client.incr("#{base}.count", 1_i64, consistency: "durable")
end

private def check(client : Tremula::Client, base : String) : Nil
  client.get("#{base}.map").should eq({"n" => 1, "f" => 1.5, "s" => "text", "b" => true})
  client.pttl("#{base}.short").should be_close(3_500_000, 100_000)
  client.get("#{base}.list").should eq [1, "two"]
  client.set_members("#{base}.set").should eq Set{"a", "b"}
  client.zset_score("#{base}.rank", "p1").should eq 99.5
  client.stream_len("#{base}.stream").should eq 1
  client.stream_group_info("#{base}.stream", "g").should_not be_nil if client.responds_to?(:stream_group_info)
  client.bit_get("#{base}.bits", 9_i64).should eq 1
  client.get("#{base}.count").should eq 42
end

# Clients that add numbers to lists all the time, and know which ones were confirmed.
private class Writers
  LISTS = 24
  getter confirmed = Array(Array(Int64)).new(LISTS) { Array(Int64).new }
  getter unsure = Array(Set(Int64)).new(LISTS) { Set(Int64).new }
  getter codes = Hash(String, Int32).new(0)
  @mutex = Sync::Mutex.new
  @over = Atomic(Bool).new(false)
  @done = Channel(Exception?).new

  def initialize(@programs : Array(Program))
    client = Tremula::ClusterClient.new(@programs.map { |program| {"127.0.0.1", program.port} }, write_timeout: 60.seconds)
    LISTS.times do |i|
      spawn do
        write(client, i)
        @done.send(nil)
      rescue ex
        @done.send(ex)
      end
    end
  end

  private def write(client : Tremula::ClusterClient, list : Int32) : Nil
    number = 0_i64
    until @over.get
      number += 1
      begin
        client.call("list.push", "l#{list}", [number] of Tremula::Value, Fields{"consistency" => list.even? ? "replicated" : "durable"})
        @mutex.synchronize { @confirmed[list] << number }
      rescue ex : Tremula::ClientError | IO::Error
        @mutex.synchronize do
          @unsure[list] << number
          @codes[ex.is_a?(Tremula::ClientError) ? ex.code : "IO"] += 1
        end
      end
      sleep rand(5..15).milliseconds
    end
  end

  def count : Int32
    @mutex.synchronize { @confirmed.sum(&.size) }
  end

  # Waits until they get on.
  def go_on : Nil
    before = count
    eventually(30.seconds) { count > before + 2 * LISTS }
  end

  # Everything that was confirmed is there exactly once and in order, on all nodes.
  def finish : Nil
    @over.set(true)
    LISTS.times { @done.receive.try { |ex| raise ex } }
    clients = @programs.map(&.client)
    LISTS.times do |i|
      copies = Array(Tremula::Value).new
      eventually(20.seconds) do
        copies = clients.map(&.get("l#{i}"))
        copies.uniq.size == 1
      end
      numbers = copies[0].as(Array(Tremula::Value)).map(&.as(Int64))
      numbers.should eq numbers.uniq
      (@confirmed[i] - numbers).should be_empty
      (numbers - @confirmed[i]).each { |number| @unsure[i].includes?(number).should be_true }
      numbers.should eq numbers.sort if @unsure[i].empty?
    end
  end
end

private def order : Fields
  Tremula::ValueHelpers.coerce({"customer" => "ann", "state" => "new", "total" => 500_i64, "lines" => {"l1" => {"sku" => "tea", "count" => 2_i64, "price" => 250_i64}}}).as(Fields)
end

Spec.after_suite { Program.built.each { |path| {path, "#{path}.dwarf"}.each { |file| File.delete?(file) } } }

describe "Nodes of different versions" do
  if Program.old_one?
    it "use the same data, back and forth" do
      with_programs(1) do |programs, directory|
        program = programs[0]
        8.times do |round|
          old = round.even?
          program.start(old)
          eventually(20.seconds) { in_sync?(program, 1) }
          client = program.client
          round.times { |i| check(client, "r#{i}") }
          fill(client, "r#{round}")
          # What only the journal has, too.
          client.set("last", round.to_i64, consistency: "eventual")
          client.save if round % 3 == 2
          # After half of them, the next version finds what a crash has left.
          round % 4 < 2 ? program.kill : program.stop
          stored_formats(directory).should eq Set{1}
          Dir.glob("#{directory}/tremula-journal/**/*.log").each { |path| File.open(path, &.gets).try(&.should start_with("tremula-journal ")) }
          program.start(!old)
          eventually(20.seconds) { in_sync?(program, 1) }
          eventually(20.seconds) { program.client.get("last", consistency: "primary") == round }
          check(program.client, "r#{round}")
          program.kill
        end
      end
    end

    it "upgrade one after the other, go back, and upgrade for good, while some are killed" do
      with_programs(3) do |programs, directory|
        programs.each(&.start(true))
        settle(programs)
        fill(programs[0].client, "first")
        writers = Writers.new(programs)
        writers.go_on

        # There, back, and there again. Some leave in an orderly way, and some don't.
        {false, true, false}.each_with_index do |old, round|
          programs.each_with_index do |program, i|
            (i + round).even? ? program.kill : program.stop
            writers.go_on
            program.start(old)
            settle(programs)
            writers.go_on
            check(programs[(i + 1) % 3].client, "first")
            next if programs.map(&.old?).uniq!.size == 1
            # As long as any of them is old, the others say so and leave everything as it is.
            result = programs.find! { |any| !any.old? }.client.cluster_upgrade
            result["format"].should eq 1
            result["waiting_for"].as(Array(Tremula::Value)).size.should be >= 1
          end
          # It is another node, but the same cluster.
          extra = Program.new(directory)
          extra.refused(false, Program::GATE).should match /need format 2, but the cluster uses format 1.*run `upgrade`/m
          stored_formats(directory).should eq Set{1}
        end

        # Whoever is killed right now, the cluster has one format or the other.
        spawn { programs[0].client.cluster_upgrade rescue nil }
        sleep rand(0..20).milliseconds
        programs[0].kill
        writers.go_on
        programs[0].start(false)
        settle(programs)
        eventually(20.seconds) { programs[1].client.cluster_upgrade["format"] == 2 }
        programs.each { |program| eventually { program.client.cluster_topology["format"] == 2 } }
        writers.go_on

        # Now there is no way back for a single node, and trying it does no harm.
        programs[2].kill
        programs[2].refused(true).should contain "format 2"
        writers.go_on

        # Gates, one node after the other.
        programs[2].start(false, Program::GATE)
        settle(programs)
        programs[0..1].each do |program|
          program.kill
          writers.go_on
          program.start(false, Program::GATE)
          settle(programs)
        end
        client = programs[0].client
        client.set("orders.o1", order)
        programs.each do |program|
          expect_raises(Tremula::ClientError, "REFUSED") { program.client.set("orders.o1.total", 1_i64) }
        end
        programs[1].kill
        writers.go_on
        Program.new(directory).refused(true).should contain "format 2"
        programs[1].start(false, Program::GATE)
        settle(programs)
        programs.each { |program| check(program.client, "first") }
        writers.finish

        # All at once, and from the object store alone.
        programs.each(&.kill)
        programs[0].refused(true).should contain "format 2"
        programs.each(&.start(false, Program::GATE))
        settle(programs)
        check(programs[0].client, "first")
        programs[0].client.get("orders.o1").should eq order
        expect_raises(Tremula::ClientError, "REFUSED") { programs[1].client.set("orders.o1.total", 1_i64) }

        # A gate stays until someone says that it isn't needed any more.
        programs.each(&.kill)
        programs.each(&.start(false))
        settle(programs)
        expect_raises(Tremula::ClientError, "NOGATE") { programs[1].client.set("orders.o1.total", 1_i64) }
        programs[2].kill
        programs[2].start(false, ["--drop-gate=orders.*=order"])
        settle(programs)
        programs.each { |program| eventually { program.client.set("orders.o1.total", 1_i64) rescue false } }
        puts "#{writers.count} writes confirmed, not: #{writers.codes}"
      end
    end

    it "don't wait forever for an old one that has frozen, and are safe from it when it comes back" do
      with_programs(3) do |programs, directory|
        old, a, b = programs
        old.start(true)
        [a, b].each(&.start(false))
        settle(programs)
        12.times { |i| a.client.set("k#{i}", 0_i64) }
        client = old.client
        old.freeze do
          # It could still come back in time.
          a.client.cluster_upgrade["format"].should eq 1
          eventually(30.seconds) { a.client.cluster_upgrade["format"] == 2 }
          settle([a, b])
          12.times { |i| a.client.incr("k#{i}", 1_i64) }
        end
        # Whatever it is told is either done by the others, or not done. It may not answer at all.
        done = Array(Int32).new
        12.times do |i|
          spawn do
            client.set("late#{i}", 1_i64, consistency: "replicated")
            done << i
          rescue Tremula::ClientError | IO::Error
          end
        end
        sleep 3.seconds
        done.dup.each { |i| a.client.get("late#{i}", consistency: "primary").should eq 1 }
        a.client.cluster_topology["nodes"].as(Fields).size.should eq 2
        12.times { |i| a.client.incr("k#{i}", 1_i64) }
        12.times { |i| b.client.get("k#{i}", consistency: "primary").should eq 2 }
        # Nor has it written anything of its own since.
        last = Dir.children("#{directory}/store/manifest").max
        File.open("#{directory}/store/manifest/#{last}") do |file|
          head = Bytes.new(6)
          file.read_fully(head)
          IO::ByteFormat::BigEndian.decode(UInt16, head[4, 2]).should eq 2
        end
        [a, b].each(&.kill)
        [a, b].each(&.start(false))
        settle([a, b])
        12.times { |i| a.client.get("k#{i}", consistency: "primary").should eq 2 }
      end
    end
  else
    pending "(needs #{OLD_REVISION} in the history, or TREMULA_OLD_BIN)" { }
  end
end
