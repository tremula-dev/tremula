require "file_utils"
require "tremula"
require "fiber/execution_context"

# What objects cost, compared with doing the same from the client. Needs release builds:
#
#     crystal build --release -Dexecution_context src/cli.cr -o bin/tremula
#     crystal run --release -Dexecution_context benchmarks/objects.cr -- sale
#
# `sale` compares a flash sale by method, by a batch whose guard is the version that was read before, and
# by a batch whose guard is the stock itself. `trivial` compares small calls with `incr`. `ordinary` measures
# commands that have nothing to do with objects, also for another build: `BIN=a:b`. `gates` measures what gates cost,
# with another build for comparison if `BIN` has two. `ONLY=set,incr` leaves out the rest.
alias Client = Tremula::ClusterClient
alias Fields = Hash(String, Tremula::Value)
alias Request = Tremula::Wire::Request

SECONDS = (ENV["SECONDS"]?.try(&.to_f) || 3.0).seconds
ROUNDS  = (ENV["ROUNDS"]? || "3").to_i
CLIENTS = (ENV["CLIENTS"]? || "64").split(',').map(&.to_i)
NODES   = (ENV["NODES"]? || "3").to_i
ROOT    = File.expand_path("..", __DIR__)
ONLY    = ENV["ONLY"]?.try(&.split(','))
SALE    = "--object-class=sales.*=#{ROOT}/examples/objects/flash-sale/flash_sale.wasm"
PROBE   = "--object-class=probe.*=#{ROOT}/spec/objects/probe.wasm"

class Cluster
  @processes = Array(Process).new
  @ports = Array(Int32).new
  @directory : String = File.tempname("tremula", "bench")

  def initialize(binary : String, options : Array(String), nodes : Int32 = NODES)
    Dir.mkdir_p("#{@directory}/store")
    nodes.times do
      port = TCPServer.open("127.0.0.1", 0, &.local_address.port)
      @ports << port
      arguments = ["--port=#{port}", "--workers=2", "--slots=64", "--shard-depth=sales=2", "--shard-depth=probe=2", "--shard-depth=small=2", "--shard-depth=large=2", "--store=file://#{@directory}/store"]
      @processes << Process.new(binary, arguments + options, chdir: @directory, output: Process::Redirect::Close, error: Process::Redirect::Close)
    end
    wait(nodes)
  end

  def client : Client
    Client.new(@ports.map { |port| {"127.0.0.1", port} })
  end

  private def wait(nodes : Int32) : Nil
    400.times do
      begin
        client = Tremula::Client.new("127.0.0.1", @ports[0])
        topology = client.cluster_topology
        client.close
        return if topology["nodes"].as(Fields).size == nodes && topology["slots"].as(Array(Tremula::Value)).all? do |slot|
                    slot = slot.as(Fields)
                    slot["primary"] && slot["in_sync"].as(Array(Tremula::Value)).size == Math.min(nodes, 2) - 1
                  end
      rescue IO::Error | Tremula::ClientError
      end
      sleep 50.milliseconds
    end
    raise "The cluster did not get ready"
  end

  # What all nodes have used so far.
  def cpu : Time::Span
    @processes.sum(Time::Span.zero) do |process|
      parts = `ps -o cputime= -p #{process.pid}`.strip.split(':')
      parts.reduce(0.0) { |sum, part| sum * 60 + part.to_f }.seconds
    end
  end

  def close : Nil
    @processes.each do |process|
      process.terminate(graceful: false)
      process.wait
    end
    FileUtils.rm_rf(@directory)
  end
end

record Result, rate : Float64, p50 : Float64, p99 : Float64, cpu : Float64

WORKERS = Fiber::ExecutionContext::Parallel.new("clients", 4)

# Repeats the block on `clients` fibers for a while. It gets the number of the fiber, a client, and a random
# number generator, and returns whether that counts.
def measure(cluster : Cluster, clients : Int32, &block : Int32, Client, Random -> Bool) : Result
  connections = Array.new(4) { cluster.client }
  results = Channel(Array(Int32)).new
  stop = Atomic(Bool).new(false)
  counting = Atomic(Bool).new(false)
  clients.times do |i|
    WORKERS.spawn do
      rng = Random.new
      times = Array(Int32).new(50_000)
      client = connections[i % connections.size]
      until stop.get
        began = Time.instant
        counts = counting.get
        ok = block.call(i, client, rng)
        times << (Time.instant - began).total_microseconds.to_i if ok && counts
      end
      results.send(times)
    rescue ex
      STDERR.puts ex.inspect
      results.send(Array(Int32).new)
    end
  end
  sleep 500.milliseconds
  before, began = cluster.cpu, Time.instant
  counting.set(true)
  sleep SECONDS
  counting.set(false)
  cpu, span = cluster.cpu - before, Time.instant - began
  stop.set(true)
  all = Array(Int32).new
  clients.times { all.concat(results.receive) }
  all.sort!
  connections.each(&.close)
  Result.new(all.size / span.total_seconds, all[all.size // 2] / 1000, all[all.size * 99 // 100] / 1000, cpu.total_microseconds / all.size)
end

def median(values : Array(Float64)) : Float64
  values.sort[values.size // 2]
end

# Prints the median of each number, and the range of the rates.
def report(name : String, results : Array(Result)) : Nil
  rates = results.map(&.rate)
  printf("%-58s %8.0f/s (%6.0f-%6.0f)  p50 %7.2f ms  p99 %7.2f ms  CPU %6.1f us\n", name, median(rates), rates.min, rates.max,
    median(results.map(&.p50)), median(results.map(&.p99)), median(results.map(&.cpu)))
  STDOUT.flush
end

# --- The same reservation in three ways ---

IDS = Atomic(Int64).new(0_i64)

def hold : String
  "h#{IDS.add(1)}"
end

def by_method(client : Client, item : String, level : String) : Bool
  client.call_method("#{item}.reserve", {"hold" => hold, "ttl_ms" => 60_000_i64}, consistency: level)
  true
end

def reservation(item : String, id : String) : Array(Request)
  [
    Request.new("decr", "#{item}.stock"),
    Request.new("set", "#{item}.holds.#{id}", Fields{"quantity" => 1_i64}, Fields{"ttl_ms" => 60_000_i64}),
  ]
end

RETRIES = Atomic(Int64).new(0_i64)

# After each failure it waits for a random time of up to `pause`, which doubles until it is 20 ms.
def by_version(client : Client, item : String, level : String, pause : Time::Span? = nil) : Bool
  id = hold
  loop do
    meta = client.get_meta("#{item}.stock", consistency: "primary").not_nil!
    return false if meta["value"].as(Int64) < 1
    guards = [
      Fields{"path" => "#{item}.stock", "op" => "version", "value" => meta["version"]},
      Fields{"path" => "#{item}.holds.#{id}", "op" => "not_exists"},
    ]
    return true if client.batch(reservation(item, id), guards, consistency: level)["committed"] == true
    RETRIES.add(1)
    if pause
      sleep pause * rand
      pause = Math.min(pause * 2, 20.milliseconds)
    end
  end
end

def by_value(client : Client, item : String, level : String) : Bool
  id = hold
  guards = [
    Fields{"path" => "#{item}.stock", "op" => ">=", "value" => 1_i64},
    Fields{"path" => "#{item}.holds.#{id}", "op" => "not_exists"},
  ]
  client.batch(reservation(item, id), guards, consistency: level)["committed"] == true
end

def wanted(names : Tuple) : Array(String)
  names.to_a.select { |name| ONLY.try(&.includes?(name)) != false }
end

def sale(binary : String) : Nil
  (ENV["LEVELS"]? || "replicated,durable").split(',').each do |level|
    {1, 1000}.each do |items|
      CLIENTS.each do |clients|
        results = Hash(String, Array(Result)).new { |hash, key| hash[key] = Array(Result).new }
        retries = Hash(String, Array(Float64)).new { |hash, key| hash[key] = Array(Float64).new }
        ROUNDS.times do
          wanted({"method", "retries", "retries with pauses", ">= guard"}).each do |way|
            cluster = Cluster.new(binary, [SALE])
            begin
              client = cluster.client
              items.times { |i| client.call_method("sales.i#{i}.open", {"stock" => 1_000_000_000_i64}, consistency: "eventual") }
              RETRIES.set(0)
              first = IDS.get
              results[way] << measure(cluster, clients) do |_, connection, rng|
                item = "sales.i#{rng.rand(items)}"
                case way
                when "method"   then by_method(connection, item, level)
                when ">= guard" then by_value(connection, item, level)
                when "retries"  then by_version(connection, item, level)
                else                 by_version(connection, item, level, 1.millisecond)
                end
              end
              retries[way] << RETRIES.get / (IDS.get - first)
            ensure
              cluster.close
            end
          end
        end
        puts "#{level}, #{items == 1 ? "all want the same item" : "#{items} items"}, #{clients} clients"
        results.each do |way, list|
          report(way.starts_with?("retries") ? "  #{way} (#{median(retries[way]).round(2)} each)" : "  #{way}", list)
        end
      end
    end
  end
end

def trivial(binary : String) : Nil
  {"eventual", "replicated"}.each do |level|
    results = Hash(String, Array(Result)).new { |hash, key| hash[key] = Array(Result).new }
    ROUNDS.times do
      wanted({"incr", "call incr", "call noop", "refused call"}).each do |way|
        cluster = Cluster.new(binary, [PROBE])
        begin
          results[way] << measure(cluster, CLIENTS[0]) do |_, client, rng|
            object = "probe.o#{rng.rand(1000)}"
            case way
            when "incr"      then client.incr("#{object}.number", consistency: level)
            when "call incr" then client.call_method("#{object}.incr", consistency: level)
            when "call noop" then client.call_method("#{object}.noop", consistency: level)
            else
              begin
                client.call_method("#{object}.nothing", consistency: level)
              rescue Tremula::ClientError
              end
            end
            true
          end
        ensure
          cluster.close
        end
      end
    end
    puts "#{level}, #{CLIENTS[0]} clients"
    results.each { |way, list| report("  #{way}", list) }
  end
end

def ordinary(binaries : Array(String)) : Nil
  variants = binaries.map { |binary| {File.basename(binary), binary, Array(String).new} }
  variants << {"#{File.basename(binaries.last)} with a class", binaries.last, [SALE]}
  results = Hash({String, String}, Array(Result)).new { |hash, key| hash[key] = Array(Result).new }
  works = wanted({"get", "set", "incr", "set with ttl", "batch of 3"})
  ROUNDS.times do |round|
    # Whoever comes first has no advantage.
    variants.rotate(round).each do |name, binary, options|
      cluster = Cluster.new(binary, options)
      begin
        client = cluster.client
        1000.times { |i| client.set("plain.k#{i}", Fields{"a" => 1_i64, "b" => "text", "n" => 0_i64}, consistency: "eventual") }
        works.each do |work|
          results[{work, name}] << measure(cluster, CLIENTS[0]) do |_, connection, rng|
            path = "plain.k#{rng.rand(1000)}"
            case work
            when "get"  then connection.get("#{path}.b")
            when "set"  then connection.set("#{path}.b", "another text", consistency: "eventual")
            when "incr" then connection.incr("#{path}.n", consistency: "eventual")
            when "set with ttl"
              connection.set("#{path}.t", 1_i64, ttl_ms: 200_i64, consistency: "eventual")
            else
              connection.batch([Request.new("incr", "#{path}.n"), Request.new("set", "#{path}.b", "x"), Request.new("get", "#{path}.a")], consistency: "eventual")
            end
            true
          end
        end
      ensure
        cluster.close
      end
    end
  end
  works.each { |work| variants.each { |name, _, _| report("#{work}: #{name}", results[{work, name}]) } }
end

def order(lines : Int32) : Fields
  fields = Fields{"customer" => "somebody", "state" => "new", "total" => lines.to_i64 * 30, "note" => "please ring twice"}
  fields["lines"] = Fields.new.tap { |all| lines.times { |i| all["l#{i}"] = Fields{"sku" => "sku-#{i}", "count" => 3_i64, "price" => 10_i64} } }
  fields
end

# One more of something, and what that costs.
def change_line(client : Client, order : String) : Nil
  client.batch([Request.new("incr", "#{order}.lines.l1.count"), Request.new("incr", "#{order}.total", 10_i64)], consistency: "eventual")
end

def gates(binaries : Array(String)) : Nil
  mode = File.tempname("mode", ".txt")
  File.write(mode, "accept")
  keeper = "#{ROOT}/spec/objects/gatekeeper.wasm,settings=#{mode}"
  rules = "#{ROOT}/examples/objects/order/order.wasm"
  last = binaries.last
  variants = [
    {"without gates", last, Array(String).new},
    {"gates for other paths", last, ["--object-class=others.*=#{keeper}", "--object-class=more.*=#{rules}"]},
    {"a gate that accepts everything", last, ["--object-class=small.*=#{keeper}", "--object-class=large.*=#{keeper},name=large"]},
    {"the gate for orders", last, ["--object-class=small.*=#{rules}", "--object-class=large.*=#{rules}"]},
  ]
  variants << {"#{File.basename(binaries[0])}, without gates", binaries[0], Array(String).new} if binaries.size > 1
  results = Hash({String, String}, Array(Result)).new { |hash, key| hash[key] = Array(Result).new }
  works = wanted({"get a field", "set a field", "change a line", "set a small object", "set a field in a large object", "change a line in a large object", "set a large object"})
  small, large = order(2), order(100)
  ROUNDS.times do |round|
    variants.rotate(round).each do |name, binary, options|
      cluster = Cluster.new(binary, options)
      begin
        client = cluster.client
        1000.times { |i| client.set("small.k#{i}", small, consistency: "eventual") }
        100.times { |i| client.set("large.k#{i}", large, consistency: "eventual") }
        works.each do |work|
          results[{work, name}] << measure(cluster, CLIENTS[0]) do |_, connection, rng|
            path = "small.k#{rng.rand(1000)}"
            case work
            when "get a field"                     then connection.get("#{path}.note")
            when "set a field"                     then connection.set("#{path}.note", "please be quiet", consistency: "eventual")
            when "change a line"                   then change_line(connection, path)
            when "set a small object"              then connection.set(path, small, consistency: "eventual")
            when "set a field in a large object"   then connection.set("large.k#{rng.rand(100)}.note", "please be quiet", consistency: "eventual")
            when "change a line in a large object" then change_line(connection, "large.k#{rng.rand(100)}")
            else                                        connection.set("large.k#{rng.rand(100)}", large, consistency: "eventual")
            end
            true
          end
        end
      ensure
        cluster.close
      end
    end
  end
  works.each do |work|
    # Compared within each round, because the machine isn't always equally busy.
    base = results[{work, variants[0][0]}]
    variants.each do |name, _, _|
      list = results[{work, name}]
      report("#{work}: #{name}", list)
      printf("%60s rate %+.0f%%, CPU %+.1f us\n", "in the same round:", (median(list.zip(base).map { |a, b| a.rate / b.rate }) - 1) * 100, median(list.zip(base).map { |a, b| a.cpu - b.cpu }))
    end
  end
ensure
  mode.try { |path| File.delete?(path) }
end

binaries = (ENV["BIN"]? || "#{ROOT}/bin/tremula").split(':').map { |path| File.expand_path(path) }
puts "#{NODES} nodes with 2 workers each, #{ROUNDS} rounds of #{SECONDS.total_seconds} s"
case mode = ARGV[0]?
when "sale"     then sale(binaries.last)
when "trivial"  then trivial(binaries.last)
when "ordinary" then ordinary(binaries)
when "gates"    then gates(binaries)
else                 abort "Usage: objects sale|trivial|ordinary|gates, not #{mode.inspect}"
end
