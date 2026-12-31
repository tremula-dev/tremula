require "file_utils"
require "./cluster_helper"

private alias Fields = Hash(String, Tremula::Value)

# Changes the plugins of the actual program while its nodes are killed, stopped and frozen. `CHAOS_SECONDS` makes that
# take longer, and `CHAOS_SEED` repeats the choices of a run.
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
  @process : Process?

  def initialize(@directory : String)
    @port = loop do
      port = rand(10_000..30_000)
      TCPServer.new("127.0.0.1", port).close
      break port
    rescue Socket::BindError
    end
    start
  end

  def start : Nil
    log = File.open("#{@directory}/#{@port}.log", "a")
    @process = Process.new(
      Program.path, ["--port=#{@port}", "--workers=2", "--store=file://#{@directory}/store", "--slots=16", "--lease-ttl=1000", "--shard-depth=users=2"],
      chdir: @directory, output: log, error: log
    )
    log.close
  end

  def kill(gently = false) : Nil
    process = @process || return
    @process = nil
    process.terminate(graceful: gently)
    process.wait
  end

  def running? : Bool
    !@process.nil?
  end

  def freeze(span : Time::Span) : Nil
    process = @process || return
    process.signal(:stop)
    sleep span
  ensure
    process.try(&.signal(:cont))
  end

  def shell(*commands : String) : {Bool, String}
    output = IO::Memory.new
    status = Process.run(Program.path, ["shell", "--port=#{@port}"] + commands.map { |command| "--execute=#{command}" }.to_a, chdir: @directory, output: output, error: output)
    {status.success?, output.to_s}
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

private def in_sync?(client : Tremula::Client, nodes : Int32) : Bool
  topology = client.cluster_topology
  topology["nodes"].as(Fields).size == nodes && topology["slots"].as(Array(Tremula::Value)).all? do |slot|
    slot = slot.as(Fields)
    !slot["primary"].nil? && slot["in_sync"].as(Array(Tremula::Value)).size == 1
  end
rescue IO::Error | Tremula::ClientError
  false
end

private def with_programs(count : Int32, & : Array(Program), String ->) : Nil
  directory = File.tempname("tremula", "plugins")
  Dir.mkdir(directory)
  File.write("#{directory}/keeper.wasm", File.read("#{__DIR__}/objects/gatekeeper.wasm"))
  File.write("#{directory}/name.txt", "name")
  programs = Array(Program).new
  begin
    count.times { programs << Program.new(directory) }
    client = programs[0].client
    eventually(30.seconds) { in_sync?(client, count) }
    client.cluster_upgrade["format"].should eq 2
    yield programs, directory
  rescue ex
    puts "The logs are in #{directory}"
    raise ex
  else
    programs.each(&.kill)
    FileUtils.rm_rf(directory)
  ensure
    programs.each(&.kill)
  end
end

describe "Plugins of real nodes" do
  it "are changed with the shell" do
    with_programs(2) do |programs, _|
      programs[0].shell("set users.a {\"name\": 1}")[0].should be_true
      worked, output = programs[1].shell("plugin attach users.* names keeper.wasm settings=name.txt")
      {worked, output.includes?("INVALIDDATA")}.should eq({false, true})
      programs[1].shell("plugin attach users.* names keeper.wasm settings=name.txt mode=report", "gates")[1].should contain "refused: 1"
      programs[0].shell("plugin attach users.* names mode=enforce force")[0].should be_true
      programs[1].shell("set users.b.name 1")[1].should contain "REFUSED"
      programs[1].shell("plugin list")[1].should match /mode: "enforce".*former.*mode: "report"/m
      programs[1].shell("plugin rollback users.* names", "set users.b.name 1")[0].should be_true
      programs[0].shell("plugin detach users.* names", "plugin prune", "plugin list")[1].should contain "stored: []"
      programs[0].shell("plugin attach users.*")[1].should contain "plugin put FILE"
    end
  end

  seconds = ENV["CHAOS_SECONDS"]?.try(&.to_i) || 20
  it "are the same everywhere, whoever is killed in the meantime (#{seconds} s)" do
    seed = ENV["CHAOS_SEED"]?.try(&.to_u64) || Random.rand(1_000_000).to_u64
    puts "CHAOS_SEED=#{seed}"
    with_programs(3) do |programs, _|
      rng = Random.new(seed)
      component, settings = programs[0].client.plugin_put(File.read("#{__DIR__}/objects/gatekeeper.wasm").to_slice), programs[0].client.plugin_put("name".to_slice)
      over = false
      # Odd from when a gate is certain to be in effect until somebody wants to change that.
      enforced = Atomic(Int32).new(0)
      violations = Array(String).new
      written = Atomic(Int32).new(0)
      refused = Atomic(Int32).new(0)
      confirmed = Array(Hash(String, Tremula::Value)).new(4) { Hash(String, Tremula::Value).new }
      done = Channel(Nil).new
      seeds = programs.map { |program| {"127.0.0.1", program.port} }

      4.times do |fiber|
        spawn do
          random = Random.new(seed + fiber)
          client = Tremula::ClusterClient.new(seeds, write_timeout: 5.seconds)
          i = 0
          until over
            path = "users.f#{fiber}_#{(i += 1) % 200}"
            value : Tremula::Value = random.rand(10) == 0 ? i.to_i64 : "x#{i}"
            before = enforced.get
            begin
              client.set("#{path}.name", value, consistency: "replicated")
              written.add(1)
              confirmed[fiber][path] = value
              violations << "#{path} = #{value}" if value.is_a?(Int64) && before.odd? && enforced.get == before
            rescue ex : Tremula::ClientError
              # Only these are certain not to have happened.
              ex.code == "REFUSED" ? refused.add(1) : confirmed[fiber].delete(path)
            rescue IO::Error
              confirmed[fiber].delete(path)
            end
            sleep 1.millisecond
          end
          client.close
          done.send(nil)
        end
      end

      spawn do
        chaos = Random.new(seed + 100)
        until over
          sleep chaos.rand(100..1_500).milliseconds
          victim = programs[chaos.rand(3)]
          case chaos.rand(6)
          when 0..2 then victim.kill
          when 3    then victim.kill(gently: true)
          else           victim.freeze(chaos.rand(50..2_000).milliseconds)
          end
          sleep chaos.rand(500).milliseconds
          victim.start unless victim.running?
          eventually(60.seconds) { in_sync?(victim.client, 3) } if chaos.rand(3) > 0
        end
        done.send(nil)
      end

      outcomes = Hash(String, Int32).new(0)
      version = 1_000_000_i64
      deadline = Time.instant + seconds.seconds
      while Time.instant < deadline
        enforced.add(1) if enforced.get.odd?
        kind = {"attach", "attach", "report", "detach", "prune", "rollback"}.sample(rng)
        begin
          client = programs[rng.rand(3)].client
          result = case kind
                   when "attach", "report"
                     version += 1
                     # They may have been pruned.
                     client.plugin_put(File.read("#{__DIR__}/objects/gatekeeper.wasm").to_slice)
                     client.plugin_put("name".to_slice)
                     client.plugin_attach("users.*", "names", component, settings, report: kind == "report", instructions: version, force: rng.rand(4) > 0)
                   when "rollback" then client.plugin_roll_back("users.*", "names", force: true)
                   when "detach"   then client.plugin_detach("users.*", "names")
                   else
                     client.plugin_prune
                     nil
                   end
          outcomes[kind] += 1
          if kind == "attach" && result && result["unconfirmed"].as(Array(Tremula::Value)).empty?
            enforced.add(1)
            known = {"before", "late"}.sum { |key| result[key].as(Fields)["refused"].as(Int64) }
            sleep rng.rand(500).milliseconds
            found = (programs[rng.rand(3)].client.gate_check["refused"].as(Int64) rescue 0_i64)
            violations << "#{found} objects are wrong, but only #{known} were known" if found > known
          end
          client.close
        rescue ex : Tremula::ClientError
          outcomes["#{kind}: #{ex.code}"] += 1
        rescue IO::Error
          outcomes["#{kind}: no answer"] += 1
        end
        sleep rng.rand(200).milliseconds
      end
      over = true
      5.times { done.receive }
      violations.first(5).should eq [] of String

      client = programs[0].client
      eventually(60.seconds) { in_sync?(client, 3) }
      # Nothing is left of what was begun.
      eventually(20.seconds) { client.plugin_list["pending"]?.nil? }
      lists = programs.map(&.client.plugin_list["plugins"])
      lists.uniq!.size.should eq 1
      # Prune may have deleted them.
      client.plugin_put(File.read("#{__DIR__}/objects/gatekeeper.wasm").to_slice)
      client.plugin_put("name".to_slice)
      # What was there before may only have reported.
      client.plugin_attach("users.*", "names", component, settings, report: false, force: true)["unconfirmed"].should eq [] of String
      programs.each { |program| expect_raises(Tremula::ClientError, "REFUSED") { program.client.set("users.new.name", 1_i64) } }
      lost = confirmed.sum { |all| all.count { |path, value| client.get("#{path}.name", consistency: "primary") != value } }
      lost.should eq 0
      puts "#{written.get} writes, #{refused.get} refused. #{outcomes.to_a.sort_by!(&.[0]).map { |what, count| "#{what} #{count}" }.join(", ")}"
    end
  end
end
