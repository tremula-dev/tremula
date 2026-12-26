require "file_utils"
require "../src/taskhive"
{% if flag?(:execution_context) %}
  require "fiber/execution_context"
{% end %}

private def format_num(n : Int64) : String
  n.to_s.reverse.gsub(/(\d{3})(?=\d)/, "\\1,").reverse
end

private def percentile(sorted : Array(Int64), pct : Float64) : Int64
  return 0_i64 if sorted.empty?
  idx = ((sorted.size - 1) * pct).round.to_i32.clamp(0, sorted.size - 1)
  sorted[idx]
end

private def wait_for_server(port : Int32) : Nil
  50.times do
    begin
      c = TaskHive::Client.new("127.0.0.1", port)
      c.ping
      c.close
      return
    rescue
      sleep 20.milliseconds
    end
  end
  raise "Server on port #{port} did not become ready"
end

private def spawn_server_process(port : Int32, workers : Int32 = 4, store : String? = nil) : Process
  args = [
    "--host=127.0.0.1",
    "--port=#{port}",
    "--workers=#{workers}",
    "--shard-depth=sessions=2",
  ]
  args << "--store=#{store}" if store
  # What writes to the cluster wait for: durable, unless this says something else.
  ENV["WRITE_CONSISTENCY"]?.try { |name| args << "--write-consistency=#{name}" }
  Process.new("#{ENV["TASKHIVE_BIN"]? || "./bin/taskhive"}", args, output: Process::Redirect::Close, error: Process::Redirect::Close)
end

# Waits until every slot of the cluster has a primary and a replica.
private def wait_for_replicas(port : Int32, nodes : Int32) : Nil
  client = TaskHive::Client.new("127.0.0.1", port)
  300.times do
    topology = client.cluster_topology
    return if topology["nodes"].as(Hash(String, TaskHive::Value)).size == nodes &&
              topology["slots"].as(Array(TaskHive::Value)).all? do |slot|
                slot = slot.as(Hash(String, TaskHive::Value))
                slot["primary"] && slot["in_sync"].as(Array(TaskHive::Value)).size == 1
              end
    sleep 100.milliseconds
  end
  raise "The cluster did not get ready"
ensure
  client.try &.close
end

private def make_session(i : Int32) : Hash(String, TaskHive::Value)
  Hash(String, TaskHive::Value){
    "user"  => Hash(String, TaskHive::Value){"id" => i.to_i64, "name" => "user_#{i}", "role" => "member"},
    "views" => 0_i64,
    "prefs" => Hash(String, TaskHive::Value){"theme" => "light"},
    "cart"  => [
      Hash(String, TaskHive::Value){"sku" => "book-#{i}", "qty" => 1_i64}.as(TaskHive::Value),
      Hash(String, TaskHive::Value){"sku" => "pen-#{i}", "qty" => 3_i64}.as(TaskHive::Value),
    ] of TaskHive::Value,
  }
end

private def seed_sessions(port : Int32, count : Int32) : Nil
  client = TaskHive::Client.new("127.0.0.1", port)
  batch_size = 64
  i = 0
  while i < count
    n = Math.min(batch_size, count - i)
    reqs = Array(TaskHive::Wire::Request).new(n) do |offset|
      idx = i + offset
      TaskHive::Wire::Request.new("set", "sessions.s#{idx}", make_session(idx))
    end
    client.pipeline(reqs)
    i += n
  end
  client.close
end

# Mixed realistic session workload (batch of 32 ops per pipeline call):
#   50% nested leaf GET, 20% surgical INCR, 15% nested SET, 10% STREAM.ADD, 5% pathological filter query
private def build_mixed_batch(rng : Random, session_count : Int32, batch_size : Int32 = 32) : Array(TaskHive::Wire::Request)
  Array(TaskHive::Wire::Request).new(batch_size) do
    sid = rng.rand(session_count)
    roll = rng.rand(100)
    if roll < 50
      TaskHive::Wire::Request.new("get", "sessions.s#{sid}.user.name")
    elsif roll < 70
      TaskHive::Wire::Request.new("incr", "sessions.s#{sid}.views")
    elsif roll < 85
      TaskHive::Wire::Request.new("set", "sessions.s#{sid}.prefs.theme", "dark")
    elsif roll < 95
      TaskHive::Wire::Request.new("stream.add", "sessions.s#{sid}.events", "click", opts: Hash(String, TaskHive::Value){"max_len" => 50_i64})
    else
      TaskHive::Wire::Request.new("get", "sessions.s#{sid}.cart[?(@.qty > 1)].sku")
    end
  end
end

private def run_loaded_benchmark(
  label : String,
  ports : Array(Int32),
  num_clients : Int32,
  session_count : Int32,
  batches_per_client : Int32,
  batch_size : Int32 = 32,
) : Nil
  done = Channel(Array(Int64)).new(num_clients)
  {% if flag?(:execution_context) %}
    client_ctx = Fiber::ExecutionContext::Parallel.new("bench-clients", maximum: 4)
  {% end %}
  t_start = Time.instant

  num_clients.times do |cid|
    target_port = ports[cid % ports.size]
    worker_fn = -> do
      rng = Random.new(1000 + cid)
      latencies = Array(Int64).new(batches_per_client)
      c = TaskHive::Client.new("127.0.0.1", target_port)
      begin
        batches_per_client.times do
          reqs = build_mixed_batch(rng, session_count, batch_size)
          bt0 = Time.instant
          c.pipeline(reqs)
          latencies << (Time.instant - bt0).total_microseconds.to_i64
        end
      ensure
        c.close
        done.send(latencies)
      end
    end
    {% if flag?(:execution_context) %}
      client_ctx.spawn { worker_fn.call }
    {% else %}
      spawn { worker_fn.call }
    {% end %}
  end

  all_lat = Array(Int64).new(num_clients * batches_per_client)
  num_clients.times { all_lat.concat(done.receive) }
  elapsed = Time.instant - t_start

  all_lat.sort!
  total_ops = num_clients.to_i64 * batches_per_client * batch_size
  ops_sec = (total_ops / elapsed.total_seconds).round.to_i64
  p50 = percentile(all_lat, 0.50)
  p95 = percentile(all_lat, 0.95)
  p99 = percentile(all_lat, 0.99)

  printf "%-42s %10s ops/sec  | batch(%d) p50=%4dµs p95=%4dµs p99=%5dµs\n",
    label, format_num(ops_sec), batch_size, p50, p95, p99
end

puts "=== TaskHive v#{TaskHive::VERSION} Scaling Benchmark (Separate Server Processes, --release) ==="
puts "Workload: 50% nested GET, 20% INCR, 15% nested SET, 10% STREAM.ADD, 5% filter query"
puts ""

# ------------------------------------------------------------------
# 1. Parallel Worker Scaling (1 -> 2 -> 4 -> 8 OS threads, 32 clients, 10k sessions)
# ------------------------------------------------------------------
puts "--- 1. Parallel ExecutionContext Scaling (32 clients, 10k sessions, 1 server process) ---"
[1, 2, 4, 8].each do |w|
  pw = rand(53_000..57_000)
  sw = spawn_server_process(pw, workers: w)
  begin
    wait_for_server(pw)
    seed_sessions(pw, 10_000)
    run_loaded_benchmark("#{w} worker thread(s) (32 clients, 10k)", [pw], 32, 10_000, 80)
  ensure
    sw.terminate rescue nil
    sw.wait rescue nil
  end
end

# ------------------------------------------------------------------
# 2. Client Concurrency Scaling (10,000 sessions, 4 workers)
# ------------------------------------------------------------------
puts ""
puts "--- 2. Client Concurrency Scaling (10,000 sessions, 4 workers) ---"
port1 = rand(53_000..57_000)
srv1 = spawn_server_process(port1)
begin
  wait_for_server(port1)
  seed_sessions(port1, 10_000)

  run_loaded_benchmark(" 8 concurrent clients (10k sessions)", [port1], 8, 10_000, 150)
  run_loaded_benchmark("32 concurrent clients (10k sessions)", [port1], 32, 10_000, 80)
  run_loaded_benchmark("64 concurrent clients (10k sessions)", [port1], 64, 10_000, 50)
ensure
  srv1.terminate rescue nil
  srv1.wait rescue nil
end

# ------------------------------------------------------------------
# 3. Keyspace Size Scaling (1k -> 10k -> 50k nested session trees)
# ------------------------------------------------------------------
puts ""
puts "--- 3. Keyspace Size Scaling (32 concurrent clients, 1 server process) ---"
[1_000, 10_000, 50_000].each do |sz|
  p_sz = rand(53_000..57_000)
  s_sz = spawn_server_process(p_sz)
  begin
    wait_for_server(p_sz)
    seed_sessions(p_sz, sz)
    info_client = TaskHive::Client.new("127.0.0.1", p_sz)
    mem_mb = (info_client.info["used_memory"].as(Int64) / (1024.0 * 1024.0)).round(1)
    info_client.close

    run_loaded_benchmark("#{format_num(sz.to_i64)} sessions (#{mem_mb} MiB)", [p_sz], 32, sz, 60)
  ensure
    s_sz.terminate rescue nil
    s_sz.wait rescue nil
  end
end

# ------------------------------------------------------------------
# 4. Horizontal Cluster Scaling (1 node vs. 3-node cluster of separate processes)
# ------------------------------------------------------------------
puts ""
puts "--- 4. Horizontal Cluster Scaling (3 separate server processes, 1-hop ClusterClient) ---"
base = rand(54_000..57_500)
pa, pb, pc = base, base + 1, base + 2
store = File.tempname("taskhive", "bench")
Dir.mkdir(store)
na, nb, nc = {pa, pb, pc}.map { |port| spawn_server_process(port, store: "file://#{store}") }
begin
  wait_for_server(pa)
  wait_for_server(pb)
  wait_for_server(pc)
  wait_for_replicas(pa, 3)

  # Seed 10,000 sessions across the 3-node cluster
  seed_sessions(pa, 10_000)

  # Direct 1-hop routing via ClusterClient across 24 concurrent workers
  num_workers = 24
  ops_per_worker = 1_500
  done_c = Channel(Array(Int64)).new(num_workers)
  t0 = Time.instant

  num_workers.times do |wid|
    spawn do
      rng = Random.new(5000 + wid)
      lats = Array(Int64).new(ops_per_worker)
      cc = TaskHive::ClusterClient.new([{"127.0.0.1", pa}, {"127.0.0.1", pb}, {"127.0.0.1", pc}])
      begin
        ops_per_worker.times do
          sid = rng.rand(10_000)
          ot0 = Time.instant
          if rng.rand(2) == 0
            cc.get("sessions.s#{sid}.user.name")
          else
            cc.incr("sessions.s#{sid}.views")
          end
          lats << (Time.instant - ot0).total_microseconds.to_i64
        end
      ensure
        cc.close
        done_c.send(lats)
      end
    end
  end

  cluster_lats = Array(Int64).new(num_workers * ops_per_worker)
  num_workers.times { cluster_lats.concat(done_c.receive) }
  c_elapsed = Time.instant - t0
  cluster_lats.sort!
  c_total = num_workers.to_i64 * ops_per_worker
  c_ops = (c_total / c_elapsed.total_seconds).round.to_i64
  printf "%-42s %10s ops/sec  | 1-hop op p50=%4dµs p95=%4dµs p99=%5dµs\n",
    "3-node cluster (24 ClusterClients, 1-hop)", format_num(c_ops),
    percentile(cluster_lats, 0.50), percentile(cluster_lats, 0.95), percentile(cluster_lats, 0.99)

  # Parallel pipelined ClusterClient#pipeline(32) across 3 nodes!
  num_pipe_workers = 24
  batches_each = 80
  done_cp = Channel(Array(Int64)).new(num_pipe_workers)
  {% if flag?(:execution_context) %}
    cluster_client_ctx = Fiber::ExecutionContext::Parallel.new("bench-cluster-clients", maximum: 4)
  {% end %}
  t0p = Time.instant

  num_pipe_workers.times do |wid|
    fn = -> do
      rng = Random.new(9000 + wid)
      lats = Array(Int64).new(batches_each)
      cc = TaskHive::ClusterClient.new([{"127.0.0.1", pa}, {"127.0.0.1", pb}, {"127.0.0.1", pc}])
      begin
        batches_each.times do
          reqs = build_mixed_batch(rng, 10_000, 32)
          bt0 = Time.instant
          cc.pipeline(reqs)
          lats << (Time.instant - bt0).total_microseconds.to_i64
        end
      ensure
        cc.close
        done_cp.send(lats)
      end
    end
    {% if flag?(:execution_context) %}
      cluster_client_ctx.spawn { fn.call }
    {% else %}
      spawn { fn.call }
    {% end %}
  end

  cp_lats = Array(Int64).new(num_pipe_workers * batches_each)
  num_pipe_workers.times { cp_lats.concat(done_cp.receive) }
  cp_elapsed = Time.instant - t0p
  cp_lats.sort!
  cp_total = num_pipe_workers.to_i64 * batches_each * 32
  cp_ops = (cp_total / cp_elapsed.total_seconds).round.to_i64
  printf "%-42s %10s ops/sec  | batch(32) p50=%4dµs p95=%4dµs p99=%5dµs\n",
    "3-node cluster (24 ClusterClients, pipe)", format_num(cp_ops),
    percentile(cp_lats, 0.50), percentile(cp_lats, 0.95), percentile(cp_lats, 0.99)
ensure
  na.terminate rescue nil
  nb.terminate rescue nil
  nc.terminate rescue nil
  na.wait rescue nil
  nb.wait rescue nil
  nc.wait rescue nil
  FileUtils.rm_rf(store)
end
