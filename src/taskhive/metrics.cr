require "./types"
require "./engine"

module TaskHive
  # Lightweight in-memory observability collector tracking command throughput,
  # error counts, per-op distribution, and rolling p50/p95/p99 latencies (microseconds).
  class MetricsCollector
    LATENCY_WINDOW = 1024

    @total_commands = Atomic(Int64).new(0_i64)
    @total_errors = Atomic(Int64).new(0_i64)
    @op_counts = Hash(String, Int64).new
    @latencies_us = Array(Int64).new(LATENCY_WINDOW)
    @latency_idx = 0
    @mutex = Mutex.new

    # Lock-free atomic increment on every command; returns true on 1-in-16 commands
    # to sample latency + op histogram without mutex contention on the hot path.
    def tick_and_should_sample? : Bool
      (@total_commands.add(1_i64) & 15_i64) == 0_i64
    end

    def record_error : Nil
      @total_errors.add(1_i64)
    end

    def record_sample(op : String, elapsed_us : Int64, error : Bool = false) : Nil
      @total_errors.add(1_i64) if error

      @mutex.synchronize do
        @op_counts[op] = (@op_counts[op]? || 0_i64) + 16_i64
        if @latencies_us.size < LATENCY_WINDOW
          @latencies_us << elapsed_us
        else
          @latencies_us[@latency_idx] = elapsed_us
          @latency_idx = (@latency_idx + 1) % LATENCY_WINDOW
        end
      end
    end

    def record(op : String, elapsed_us : Int64, error : Bool = false) : Nil
      @total_commands.add(1_i64)
      @total_errors.add(1_i64) if error

      @mutex.synchronize do
        @op_counts[op] = (@op_counts[op]? || 0_i64) + 1_i64
        if @latencies_us.size < LATENCY_WINDOW
          @latencies_us << elapsed_us
        else
          @latencies_us[@latency_idx] = elapsed_us
          @latency_idx = (@latency_idx + 1) % LATENCY_WINDOW
        end
      end
    end

    def snapshot : Hash(String, Value)
      ops_copy, sorted = @mutex.synchronize do
        o = Hash(String, Value).new(initial_capacity: @op_counts.size)
        @op_counts.each { |k, v| o[k] = v }
        {o, @latencies_us.sort}
      end

      p50 = percentile(sorted, 0.50)
      p95 = percentile(sorted, 0.95)
      p99 = percentile(sorted, 0.99)

      Hash(String, Value){
        "total_commands" => @total_commands.get,
        "total_errors"   => @total_errors.get,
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

    private def percentile(sorted : Array(Int64), pct : Float64) : Int64
      return 0_i64 if sorted.empty?
      idx = ((sorted.size - 1) * pct).round.to_i32.clamp(0, sorted.size - 1)
      sorted[idx]
    end
  end
end
