require "file_utils"
require "./cluster_helper"

private alias Fields = Hash(String, Tremula::Value)

# Runs flash sales on the actual program while its nodes are killed. `CHAOS_SECONDS` makes that take
# longer, and `CHAOS_SEED` repeats the choices of a run.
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

  def self.free_port : Int32
    loop do
      port = rand(10_000..30_000)
      TCPServer.new("127.0.0.1", port).close
      return port
    rescue Socket::BindError
    end
  end

  EXAMPLES = File.expand_path("../examples/objects", __DIR__)
  KEEPER   = "#{__DIR__}/objects/gatekeeper.wasm"

  def initialize(@directory : String)
    @port = Program.free_port
    File.write("#{@directory}/mode.txt", "sale")
    start
  end

  # The journal goes with the port, so this is the same node again.
  def start : Nil
    log = File.open("#{@directory}/#{@port}.log", "a")
    @process = Process.new(Program.path, [
      "--port=#{@port}", "--workers=2", "--store=file://#{@directory}/store", "--slots=32", "--lease-ttl=1000", "--flush-interval=20",
      "--shard-depth=orders=2", "--object-class=orders.*=#{EXAMPLES}/order/order.wasm", "--object-class=sales.*=#{KEEPER},settings=#{@directory}/mode.txt",
      "--shard-depth=sales=2", "--object-class=sales.*=#{EXAMPLES}/flash-sale/flash_sale.wasm",
    ], chdir: @directory, output: log, error: log)
    log.close
  end

  def kill : Nil
    process = @process || return
    @process = nil
    ended = process.terminated?
    process.terminate(graceful: false) unless ended
    status = process.wait
    raise "Node #{@port} has ended by itself: #{status}" if ended
  end

  # The end of what it has said.
  def log : String
    "Node #{@port}, #{running? ? "running" : "ended"}:\n#{File.read_lines("#{@directory}/#{@port}.log").last(25).join('\n')}"
  end

  def stop : Nil
    process = @process || return
    @process = nil
    process.terminate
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

# What clients were told.
private class Told
  getter mutex = Sync::Mutex.new
  getter confirmed = Hash({Int32, String}, Int64).new
  getter not_confirmed = Set({Int32, String}).new
  getter counts = Hash(String, Int32).new(0)
  # When the clients have to stop.
  property? over = false

  def count(what : String) : Nil
    @mutex.synchronize { @counts[what] += 1 }
  end
end

private ITEMS =      12
private STOCK = 150_i64

private def in_sync?(client : Tremula::Client, nodes : Int32) : Bool
  topology = client.cluster_topology
  topology["nodes"].as(Fields).size == nodes && topology["slots"].as(Array(Tremula::Value)).all? do |slot|
    slot = slot.as(Fields)
    !slot["primary"].nil? && slot["in_sync"].as(Array(Tremula::Value)).size == 1
  end
rescue IO::Error | Tremula::ClientError
  false
end

# Buys until the end, like customers who don't always make up their minds.
private def buy(client : Tremula::ClusterClient, name : String, rng : Random, told : Told) : Nil
  round = 0
  until told.over?
    round += 1
    item, id = rng.rand(ITEMS), "#{name}_#{round}"
    quantity = rng.rand(1..3).to_i64
    begin
      client.call_method("sales.i#{item}.reserve", {"hold" => id, "quantity" => quantity, "ttl_ms" => rng.rand(100..3_000).to_i64})
      told.count("reserved")
    rescue ex : Tremula::ClientError
      told.count(ex.message.not_nil!.includes?("sold-out") ? "sold out" : "reserve: #{ex.message.not_nil![0, 40]}")
      sleep rng.rand(20).milliseconds
      next unless ex.code == "TIMEOUT" || ex.code == "NOSTORE"
    end
    sleep rng.rand(300).milliseconds if rng.rand(3) == 0
    case rng.rand(10)
    when 0..2
      begin
        sold = client.call_method("sales.i#{item}.confirm", {"hold" => id}).as(Int64)
        told.mutex.synchronize { told.confirmed[{item, id}] = sold }
        told.count("confirmed")
      rescue ex : Tremula::ClientError
        told.count("confirm: #{ex.message.not_nil![0, 20]}")
        told.mutex.synchronize { told.not_confirmed << {item, id} } if ex.code == "REFUSED"
      end
    when 3..5
      begin
        client.call_method("sales.i#{item}.cancel", {"hold" => id})
        told.count("cancelled")
      rescue ex : Tremula::ClientError
        told.count("cancel: #{ex.message.not_nil![0, 20]}")
      end
    end
  end
end

# Paid ones stay, so there have to be enough.
private ORDERS = 200

private def fresh_order(rng : Random) : Tremula::Value
  lines = %w[a b c].sample(rng.rand(0..3), rng).to_h { |name| {name, fresh_line(rng.rand(1..3))} }
  Tremula::ValueHelpers.coerce({"customer" => "ann", "state" => "new", "total" => lines.sum { |_, line| line["count"].as(Int32) * PRICE }, "lines" => lines})
end

private PRICE = 7

private def fresh_line(count : Int32)
  {"sku" => "s", "count" => count, "price" => PRICE}
end

# What is wrong with an order, by rules of its own.
private def flaw(order : Tremula::Value) : String?
  return if order.nil?
  fields = order.as?(Fields) || return "no map"
  lines = fields["lines"]?.as?(Fields)
  return "fields #{fields.keys}" unless (fields.keys - ["note"]).sort! == ["customer", "lines", "state", "total"]
  return "state" unless fields["state"].in?("new", "paid", "sent")
  return "note" unless fields["note"]?.nil? || fields["note"].as?(String).try { |note| note.size <= 200 }
  counts = lines.try { |all| all.each_value.map { |line| line.as?(Fields).try { |parts| parts["count"]?.as?(Int64) if parts.keys.sort! == ["count", "price", "sku"] } }.to_a }
  return "lines" unless counts && counts.all?(&.try(&.>=(1)))
  "total" unless fields["total"] == counts.sum(0_i64, &.not_nil!) * PRICE
end

# Changes orders in all kinds of ways, half of which would break them.
private def meddle(client : Tremula::ClusterClient, observers : Array(Tremula::ClusterClient), rng : Random, told : Told) : Nil
  request = ->(op : String, path : String, value : Tremula::Value) { Tremula::Wire::Request.new(op, path, value) }
  until told.over?
    order = "orders.o#{rng.rand(ORDERS)}"
    # Whether it can be right, depending on what is there.
    possible = true
    level = {"durable", "replicated", "eventual"}.sample(rng)
    begin
      line = "#{order}.lines.#{%w[a b c].sample(rng)}"
      case rng.rand(16)
      when 0..1 then client.set(order, fresh_order(rng), consistency: level)
      when 2..4
        more = {-1_i64, 1_i64, 2_i64}.sample(rng)
        client.batch([request.call("incr", "#{line}.count", more), request.call("incr", "#{order}.total", more * PRICE)], consistency: level)
      when 5    then client.batch([request.call("set", line, Tremula::ValueHelpers.coerce(fresh_line(1))), request.call("incr", "#{order}.total", PRICE.to_i64)], consistency: level)
      when 6..7 then client.set("#{order}.state", {"new", "paid", "sent"}.sample(rng), consistency: level)
      when 8    then client.set("#{order}.note", "x" * rng.rand(200), consistency: level)
      when 9    then client.del(order)
      when 10   then client.batch([request.call("del", order, nil), request.call("set", order, fresh_order(rng))], consistency: level)
      when 11   then client.expire(order, rng.rand(100..2_000).to_i64)
      else
        possible = false
        case rng.rand(8)
        when 0 then client.incr("#{order}.total", 1_i64, consistency: level)
        when 1 then client.set("#{order}.wrong", 1_i64, consistency: level)
        when 2 then client.set(order, {"state" => "new"}, consistency: level)
        when 3 then client.set("#{order}.state", "lost", consistency: level)
        when 4 then client.set(line, Tremula::ValueHelpers.coerce(fresh_line(0)), consistency: level)
        when 5 then client.batch([request.call("set", order, fresh_order(rng)), request.call("del", "#{order}.state", nil)], consistency: level)
        when 6 then client.set("#{order}.customer", "bob", ttl_ms: 500_i64, consistency: level)
        else        client.set("#{order}.lines", 1_i64, consistency: level)
        end
        raise "A write that breaks #{order} was accepted"
      end
      told.count("orders changed")
    rescue ex : Tremula::ClientError
      told.count("orders: #{ex.code}#{" (never possible)" unless possible}")
    end
    begin
      problem = flaw(observers.sample(rng).get(order))
      raise "#{order} is broken: #{problem}" if problem
    rescue ex : Tremula::ClientError
      told.count("orders not read: #{ex.code}")
    rescue IO::Error
      # None of the nodes is running.
      told.count("orders not read")
    end
    sleep rng.rand(10).milliseconds
  end
end

private def check(item : Int32, fields : Fields, told : Told) : Nil
  confirmed = fields["confirmed"]?.try(&.as(Fields)) || Fields.new
  sold = confirmed.each_value.sum(0_i64, &.as(Int64))
  held = fields["holds"]?.try(&.as(Fields).each_value.sum(0_i64, &.as(Fields)["quantity"].as(Int64))) || 0_i64
  fields["sold"].should eq sold
  (fields["stock"].as(Int64) + held + sold).should eq STOCK
  fields["stock"].as(Int64).should be >= 0
  told.confirmed.each { |(sale, id), quantity| confirmed[id]?.should eq quantity if sale == item }
  told.not_confirmed.each { |sale, id| confirmed.has_key?(id).should be_false if sale == item }
end

describe "Objects on machines that fail" do
  it "sell exactly what there is" do
    seed = ENV["CHAOS_SEED"]?.try(&.to_u64) || Random::Secure.rand(UInt32).to_u64
    rng = Random.new(seed)
    span = (ENV["CHAOS_SECONDS"]?.try(&.to_i) || 20).seconds
    directory = File.tempname("tremula", "objects")
    Dir.mkdir_p("#{directory}/store")
    puts "CHAOS_SEED=#{seed} in #{directory}"
    told = Told.new
    programs = Array.new(3) { Program.new(directory) }
    passed = false
    begin
      observer = programs[0].client
      eventually(30.seconds) { in_sync?(observer, 3) }
      seeds = programs.map { |program| {"127.0.0.1", program.port} }
      clients = Array.new(4) { Tremula::ClusterClient.new(seeds, write_timeout: 60.seconds) }
      ITEMS.times { |i| clients[0].call_method("sales.i#{i}.open", {"stock" => STOCK}).should be_true }

      done = Channel(Exception?).new
      buyers = 48
      buyers.times do |i|
        choices = Random.new(rng.next_u)
        spawn do
          buy(clients[i % clients.size], "c#{i}", choices, told)
          done.send(nil)
        rescue ex
          done.send(ex)
        end
      end

      16.times do |i|
        choices = Random.new(rng.next_u)
        spawn do
          meddle(clients[i % clients.size], clients, choices, told)
          done.send(nil)
        rescue ex
          done.send(ex)
        end
      end

      started, failures = Time.instant, 0
      while Time.instant - started < span
        sleep rng.rand(500..1_500).milliseconds
        victim = programs.sample(rng)
        failures += 1
        case rng.rand(6)
        when 0 then victim.stop
        when 1 then victim.freeze(rng.rand(200..3_000).milliseconds)
        when 2 then programs.each(&.kill)
        else        victim.kill
        end
        told.count("failures")
        sleep rng.rand(100..1_500).milliseconds
        programs.each { |program| program.start unless program.running? }
        observer = programs.sample(rng).client
        eventually(60.seconds) { in_sync?(observer, 3) }
      end
      told.over = true
      (buyers + 16).times { done.receive.try { |ex| raise ex } }
      failures.should be > 0

      # Every hold is over after a while.
      sleep 3.5.seconds
      eventually(30.seconds) do
        (0...ITEMS).all? { |i| clients[0].get("sales.i#{i}.holds", consistency: "primary").as?(Fields).try(&.empty?) != false }
      end
      puts told.counts.to_a.sort_by! { |_, count| -count }.map { |what, count| "#{what}: #{count}" }.join(", ")
      told.counts["confirmed"].should be > 0
      told.counts["orders changed"].should be > 0
      told.counts["orders: REFUSED (never possible)"].should be > 0
      ITEMS.times do |i|
        path = "sales.i#{i}"
        check(i, clients[0].get(path, consistency: "primary").as(Fields), told)
        # All nodes say the same. Those that have no copy ask another one.
        metas = programs.map { |program| program.client.get_meta(path).not_nil! }
        metas.map { |meta| {meta["version"], meta["value"]} }.uniq!.size.should eq 1
      end
      ORDERS.times do |i|
        path = "orders.o#{i}"
        # Everything that is still on its way has to arrive first.
        eventually(10.seconds) { programs.map(&.client.get_meta(path).try { |meta| {meta["version"], meta["value"]} }).uniq!.size == 1 }
        programs.each { |program| flaw(program.client.get(path)).should be_nil }
      end
      result = clients[0].call("gate.check").as(Fields)
      {result["refused"], result["failed"]}.should eq({0, 0})
      result["checked"].as(Int64).should be >= ITEMS

      # What the object store has is enough.
      programs.each(&.kill)
      FileUtils.rm_rf("#{directory}/tremula-journal")
      programs[0].start
      client = programs[0].client
      ITEMS.times { |i| eventually(30.seconds) { !client.get("sales.i#{i}", consistency: "primary").nil? rescue false } }
      ITEMS.times { |i| check(i, client.get("sales.i#{i}", consistency: "primary").as(Fields), told) }
      ORDERS.times { |i| flaw(client.get("orders.o#{i}", consistency: "primary")).should be_nil }
      passed = true
    ensure
      unless passed
        puts told.counts
        programs.each { |program| puts program.log }
      end
      programs.each do |program|
        program.kill
      rescue ex
        puts ex.message
      end
      FileUtils.rm_rf(directory) if passed
    end
  end
end
