require "sync"
require "tremula/types"
require "./engine"
require "./histogram"

module Tremula
  # Lightweight in-memory observability collector tracking command throughput,
  # error counts, per-op distribution, and HDR-histogram p50/p95/p99 latencies
  # (microseconds). Uses 16 cache-line-padded command counter shards and lock-free
  # `HDRHistogram::ConcurrentHistogram` to eliminate cross-core contention under
  # parallel worker threads.
  class MetricsCollector
    COUNTER_SHARDS =     16
    STRIDE_I64     =      8 # 64 bytes per shard (one CPU cache line)
    SAMPLE_MASK    = 63_i64

    @cmd_shards = Slice(Int64).new(COUNTER_SHARDS * STRIDE_I64, 0_i64)
    @total_errors = Atomic(Int64).new(0_i64)
    @op_counts = Hash(String, Int64).new
    @mutex = Sync::Mutex.new

    # Lock-free sharded increment (avoids global cache-line contention across workers).
    # Samples latency 1-in-64 commands (plus the first command on a shard).
    @[AlwaysInline]
    def tick_and_should_sample?(shard_id : UInt64 = 0_u64) : Bool
      slot = (shard_id & (COUNTER_SHARDS - 1).to_u64).to_i32 * STRIDE_I64
      prev = Atomic::Ops.atomicrmw(:add, @cmd_shards.to_unsafe + slot, 1_i64, :monotonic, false)
      (prev & SAMPLE_MASK) == 0_i64
    end

    def total_commands : Int64
      sum = 0_i64
      ptr = @cmd_shards.to_unsafe
      COUNTER_SHARDS.times do |i|
        sum &+= Atomic::Ops.load(ptr + i * STRIDE_I64, :monotonic, false)
      end
      sum
    end

    # How long it took until writes were confirmed, for about one in 16.
    getter confirmations = Histogram.new
    # How long the server worked on requests, for one in 64.
    getter durations = Histogram.new(Histogram::FAST)
    # Connections that were refused because there were too many, and requests that had to wait.
    getter refused = Counter.new
    getter throttled = Counter.new

    @error_codes = Hash(String, Int64).new(0_i64)

    class Counter
      @value = Atomic(Int64).new(0_i64)

      def increment : Nil
        @value.add(1_i64, :relaxed)
      end

      def value : Int64
        @value.get(:relaxed)
      end
    end

    def record_error(code : String) : Nil
      @total_errors.add(1_i64, :relaxed)
      @mutex.synchronize { @error_codes[code] += 1 }
    end

    # How often requests have failed, by error code.
    def errors : Hash(String, Int64)
      @mutex.synchronize { @error_codes.dup }
    end

    def record_sample(op : String, elapsed : Time::Span) : Nil
      @durations.add(elapsed)
      @mutex.synchronize do
        @op_counts[op] = (@op_counts[op]? || 0_i64) + (SAMPLE_MASK + 1)
      end
    end

    def snapshot : Hash(String, Value)
      ops_copy = @mutex.synchronize do
        o = Hash(String, Value).new(initial_capacity: @op_counts.size)
        @op_counts.each { |k, v| o[k] = v }
        o
      end

      snap = @durations.snapshot
      p50 = snap.value_at_percentile(50.0) // 1_000_i64
      p95 = snap.value_at_percentile(95.0) // 1_000_i64
      p99 = snap.value_at_percentile(99.0) // 1_000_i64

      Hash(String, Value){
        "total_commands" => total_commands,
        "total_errors"   => @total_errors.get(:relaxed),
        "errors"         => errors.transform_values(&.as(Value)),
        "latency_p50_us" => p50,
        "latency_p95_us" => p95,
        "latency_p99_us" => p99,
        "ops"            => ops_copy,
      }
    end

    def self.memory_top(engine : Engine, limit : Int32 = 10, now : Time = Time.utc) : Array(Value)
      roots = engine.children(".", now)
      scored = Array({String, Int64}).new(roots.size)
      roots.each do |root_key|
        if bytes = engine.memory_usage(root_key, now)
          scored << {root_key, bytes}
        end
      end
      scored.sort! { |a, b| b[1] <=> a[1] }
      scored.first(limit).map do |k, bytes|
        Hash(String, Value){"prefix" => k, "bytes" => bytes}.as(Value)
      end
    end
  end
end
