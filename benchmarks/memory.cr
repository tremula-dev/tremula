require "file_utils"
require "http/client"
require "tremula"
require "fiber/execution_context"

{% if flag?(:darwin) %}
  lib LibC
    struct RusageInfoV0
      uuid : UInt8[16]
      user_time : UInt64
      system_time : UInt64
      pkg_idle_wkups : UInt64
      interrupt_wkups : UInt64
      pageins : UInt64
      wired_size : UInt64
      resident_size : UInt64
      phys_footprint : UInt64
      proc_start_abstime : UInt64
      proc_exit_abstime : UInt64
    end

    fun proc_pid_rusage(pid : Int, flavor : Int, buffer : RusageInfoV0*) : Int
  end
{% end %}

# How much memory servers take while clients write to them for a long time, although the data doesn't grow.
# Prints the largest heap of the garbage collector and the largest footprint of any node, over time and in total,
# and fails if a heap gets larger than `LIMIT_MB`. Needs release builds:
#
#     crystal build --release -Dexecution_context src/cli.cr -o bin/tremula
#     crystal run --release -Dexecution_context benchmarks/memory.cr
#
# Several builds can be compared, in turns: `BIN=old:new`. `MODE` is `cluster`, `single` (one node with an object
# store), or `memory` (none). `OPS` counts for all clients together.
MODES   = (ENV["MODE"]? || "cluster").split(',')
WORKS   = (ENV["WORK"]? || "incr").split(',')
LEVELS  = (ENV["LEVEL"]? || "eventual").split(',')
OPS     = (ENV["OPS"]? || "3000000").to_i64
ROUNDS  = (ENV["ROUNDS"]? || "1").to_i
CLIENTS = (ENV["CLIENTS"]? || "64").to_i
OPTIONS = (ENV["OPTIONS"]? || "").split
LIMIT   = (ENV["LIMIT_MB"]? || "0").to_i64 * 1024 * 1024
TRACE   = ENV["TRACE"]? == "1"
KEYS    = 1000
MB      = 1024.0 * 1024

WORKERS = Fiber::ExecutionContext::Parallel.new("clients", 4)

class Servers
  getter ports = Array(Int32).new
  @admin_ports = Array(Int32).new
  @processes = Array(Process).new
  @directory : String = File.tempname("tremula", "memory")

  def initialize(binary : String, @mode : String)
    Dir.mkdir_p("#{@directory}/store")
    count = @mode == "cluster" ? 3 : 1
    count.times do |i|
      port, admin = free_port, free_port
      @ports << port
      @admin_ports << admin
      arguments = ["--port=#{port}", "--admin-port=#{admin}", "--workers=2", "--slots=64"]
      arguments << "--store=file://#{@directory}/store" unless @mode == "memory"
      File.open("#{@directory}/#{i}.log", "w") do |log|
        @processes << Process.new(binary, arguments + OPTIONS, env: {"DIAG" => ENV["DIAG"]?.try { |path| "#{path}.#{i}" }}, chdir: @directory, output: log, error: log)
      end
    end
    wait
  end

  private def free_port : Int32
    TCPServer.open("127.0.0.1", 0, &.local_address.port)
  end

  # Until each slot has its primary and, in a cluster, a replica.
  private def wait : Nil
    400.times do
      begin
        client = Tremula::Client.new("127.0.0.1", @ports[0])
        begin
          return client.ping if @mode == "memory"
          topology = client.cluster_topology
          return if topology["nodes"].as(Hash(String, Tremula::Value)).size == @ports.size &&
                    topology["slots"].as(Array(Tremula::Value)).all? do |slot|
                      slot = slot.as(Hash(String, Tremula::Value))
                      slot["primary"] && slot["in_sync"].as(Array(Tremula::Value)).size == Math.min(@ports.size, 2) - 1
                    end
        ensure
          client.close
        end
      rescue IO::Error | Tremula::ClientError
      end
      sleep 50.milliseconds
    end
    raise "The servers did not get ready"
  end

  def client : Tremula::Client | Tremula::ClusterClient
    return Tremula::Client.new("127.0.0.1", @ports[0]) if @mode == "memory"
    Tremula::ClusterClient.new(@ports.map { |port| {"127.0.0.1", port} })
  end

  # What all nodes have used so far.
  def cpu : Float64
    @processes.sum(0.0) do |process|
      `ps -o time= -p #{process.pid}`.strip.split(':').reduce(0.0) { |sum, part| sum * 60 + part.to_f }
    end
  end

  # The size of the heap of each node.
  def heaps : Array(Int64)
    @admin_ports.map do |port|
      HTTP::Client.get("http://127.0.0.1:#{port}/metrics").body.each_line.find!(&.matches?(/\A\w*heap_bytes /)).split.last.to_f.to_i64
    end
  end

  def footprints : Array(Int64)
    @processes.map { |process| footprint(process.pid) }
  end

  private def footprint(pid : Int64) : Int64
    {% if flag?(:darwin) %}
      LibC.proc_pid_rusage(pid.to_i32, 0, out usage)
      usage.phys_footprint.to_i64
    {% else %}
      File.read_lines("/proc/#{pid}/status").find!(&.starts_with?("RssAnon:")).split[1].to_i64 * 1024
    {% end %}
  end

  def signal(signal : Signal) : Nil
    @processes.each(&.signal(signal))
  end

  def close : Nil
    @processes.each do |process|
      process.terminate(graceful: false)
      process.wait
    end
    FileUtils.rm_rf(@directory)
  end
end

record Result, rate : Float64, p50 : Float64, p99 : Float64, cpu : Float64, heap : Int64, footprint : Int64, middle_heap : Int64

def operate(client, work : String, level : String, rng : Random) : Nil
  path = "plain.k#{rng.rand(KEYS)}"
  # A server without an object store has no levels.
  level = nil if client.is_a?(Tremula::Client)
  case work
  when "get" then client.get("#{path}.b")
  when "set" then client.set("#{path}.b", "another text", consistency: level)
  else            client.incr("#{path}.n", consistency: level)
  end
end

def measure(binary : String, mode : String, work : String, level : String) : Result
  servers = Servers.new(binary, mode)
  begin
    connections = Array.new(4) { servers.client }
    KEYS.times { |i| connections[0].set("plain.k#{i}", Hash(String, Tremula::Value){"b" => "text", "n" => 0_i64}) }
    left = Atomic(Int64).new(OPS)
    results = Channel(Array(Int32) | Exception).new
    cpu, began = servers.cpu, Time.instant
    CLIENTS.times do |i|
      WORKERS.spawn do
        rng, times = Random.new, Array(Int32).new((OPS // CLIENTS).to_i)
        while left.sub(1) > 0
          started = Time.instant
          operate(connections[i % connections.size], work, level, rng)
          times << (Time.instant - started).total_microseconds.to_i
        end
        results.send(times)
      rescue ex
        results.send(ex)
      end
    end

    heap = footprint = middle_heap = 0_i64
    look = -> do
      heap = Math.max(heap, servers.heaps.max)
      footprint = Math.max(footprint, servers.footprints.max)
    end
    times = Array(Int32).new(OPS.to_i)
    missing, step = CLIENTS, 0
    while missing > 0
      select
      when result = results.receive
        raise result if result.is_a?(Exception)
        times.concat(result)
        missing -= 1
      when timeout(250.milliseconds)
        look.call
        done = OPS - Math.max(left.get, 0_i64)
        middle_heap = heap if done <= OPS // 2
        if TRACE && done * 10 // OPS >= step
          printf("    %9d done: heaps %s MB, footprints %s MB\n", done, servers.heaps.map { |size| (size / MB).round.to_i }.join(" "), servers.footprints.map { |size| (size / MB).round.to_i }.join(" "))
          STDOUT.flush
          step += 1
        end
      end
    end
    span = Time.instant - began
    look.call
    used = servers.cpu - cpu
    if ENV["DIAG"]?
      sleep 1.second
      servers.signal(Signal::USR2)
      sleep 3.seconds
    end
    connections.each(&.close)
    times.sort!
    Result.new(times.size / span.total_seconds, times[times.size // 2] / 1000, times[times.size * 99 // 100] / 1000, used * 1_000_000 / times.size, heap, footprint, middle_heap)
  ensure
    servers.close
  end
end

def median(values : Array(Float64)) : Float64
  values.sort[values.size // 2]
end

binaries = (ENV["BIN"]? || "bin/tremula").split(':').map { |path| File.expand_path(path) }
largest = 0_i64
puts "#{OPS} operations by #{CLIENTS} clients, #{ROUNDS} rounds"
MODES.each do |mode|
  (mode == "memory" ? ["none"] : LEVELS).each do |level|
    WORKS.each do |work|
      results = Hash(String, Array(Result)).new { |hash, key| hash[key] = Array(Result).new }
      ROUNDS.times do |round|
        # Whoever comes first has no advantage.
        binaries.rotate(round).each { |binary| results[binary] << measure(binary, mode, work, level) }
      end
      binaries.each do |binary|
        list = results[binary]
        largest = Math.max(largest, list.max_of(&.heap)) if binary == binaries.last
        printf("%-8s %-10s %-5s %-12s %7.0f/s (%.0f-%.0f)  p50 %5.2f ms  p99 %6.2f ms  CPU %5.1f us  heap %4.0f MB (%s; first half %.0f)  footprint %4.0f MB\n",
          mode, level, work, File.basename(binary), median(list.map(&.rate)), list.min_of(&.rate), list.max_of(&.rate), median(list.map(&.p50)), median(list.map(&.p99)),
          median(list.map(&.cpu)), median(list.map { |result| result.heap / MB }), list.map { |result| (result.heap / MB).round.to_i }.sort!.join("-"),
          median(list.map { |result| result.middle_heap / MB }), median(list.map { |result| result.footprint / MB }))
        STDOUT.flush
      end
    end
  end
end
abort "A heap took #{(largest / MB).round.to_i} MB, more than #{LIMIT // 1024 // 1024} MB" if LIMIT > 0 && largest > LIMIT
