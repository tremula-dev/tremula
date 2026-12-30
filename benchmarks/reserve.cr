require "../src/tremula-server"

# What a reservation costs within the node: time, and memory for the garbage collector.
#
#     crystal run --release -Dexecution_context benchmarks/reserve.cr
alias Request = Tremula::Wire::Request
alias Fields = Hash(String, Tremula::Value)
alias Objects = Tremula::Objects

ROOT = File.expand_path("..", __DIR__)

def object_class(pattern : String, file : String) : Objects::ObjectClass
  Objects::ObjectClass.new(Objects::Pattern.new(pattern), File.read("#{ROOT}/#{file}").to_slice)
end

CLASSES = Objects::Classes.new.tap do |classes|
  classes.add(object_class("sales.*", "examples/objects/flash-sale/flash_sale.wasm"))
  classes.add(object_class("probe.*", "spec/objects/probe.wasm"))
end

def slot : Tremula::Cluster::Slot
  engine = Tremula::Engine.new(shard_count: 1, eviction_policy: Tremula::EvictionPolicy::NoEviction, max_memory_bytes: 0_i64)
  dispatcher = Tremula::Commands::Dispatcher.new(engine, Tremula::SubscriptionBroker.new)
  slot = Tremula::Cluster::Slot.new(engine.shards[0], dispatcher, Tremula::Cluster::LogBudget.new, -> { true })
  slot.classes = CLASSES
  slot.start_loading(1_i64)
  slot.finish_loading(1_i64) { slot.log.last_seq }
  slot.replicas(Array(String).new, Array(String).new)
  slot
end

NOW = Time.utc(2030, 1, 1)

def run(slot : Tremula::Cluster::Slot, op : String, path : String, value : Tremula::Value) : Nil
  response = slot.write(Request.new(op, path, value, nil), NOW, nil).response
  raise response if response.is_a?(Exception)
end

def measure(name : String, prepare : Tremula::Cluster::Slot ->, &work : Tremula::Cluster::Slot, Int32 ->) : Nil
  rounds = Array.new(11) do
    slot = slot()
    prepare.call(slot)
    2_000.times { |i| work.call(slot, i) }
    GC.collect
    bytes, began = GC.stats.total_bytes, Time.instant
    10_000.times { |i| work.call(slot, 2_000 + i) }
    {(Time.instant - began).total_microseconds / 10_000, (GC.stats.total_bytes - bytes) / 10_000}
  end
  times = rounds.map(&.[0]).sort!
  printf("%-22s %6.2f us (%5.2f-%5.2f)  %7.0f bytes\n", name, times[5], times[0], times[10], rounds.map(&.[1]).sort![5])
end

open = ->(slot : Tremula::Cluster::Slot) { run(slot, "call", "sales.x.open", Fields{"stock" => 1_000_000_i64}) }
measure("reserve", open) { |slot, i| run(slot, "call", "sales.x.reserve", Fields{"hold" => "h#{i}", "ttl_ms" => 60_000_i64}) }
measure("call that adds 1", ->(_slot : Tremula::Cluster::Slot) { }) { |slot, _| run(slot, "call", "probe.x.incr", Fields.new) }
measure("call that does nothing", ->(_slot : Tremula::Cluster::Slot) { }) { |slot, _| run(slot, "call", "probe.x.noop", Fields.new) }
measure("incr without a class", ->(_slot : Tremula::Cluster::Slot) { }) { |slot, _| run(slot, "incr", "plain.x.number", 1_i64) }
