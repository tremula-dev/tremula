require "http/server"
require "json"
require "log"
require "./server"
require "tremula/version"

module Tremula
  # Lightweight HTTP admin & observability server exposing:
  # - GET /healthz  -> liveness probe (JSON)
  # - GET /readyz   -> readiness probe (200 OK, or 503 while shutting down, joining a
  #                    cluster, or loading slots)
  # - GET /metrics  -> Prometheus text exposition format (0.0.4)
  class AdminHttpServer
    Log = ::Log.for(self)

    @http : HTTP::Server
    @host : String
    @port : Int32

    def initialize(@server : Server, @host : String = "127.0.0.1", @port : Int32 = 9090)
      @http = HTTP::Server.new do |ctx|
        handle_request(ctx)
      end
      @http.bind_tcp(@host, @port)
    end

    def start : Nil
      Log.info { "Admin HTTP server listening on http://#{@host}:#{@port} (/healthz, /readyz, /metrics)" }
      @http.listen
    rescue ex : IO::Error
      Log.debug { "Admin HTTP server stopped: #{ex.message}" }
    end

    def close : Nil
      @http.close rescue nil
    end

    private def handle_request(ctx : HTTP::Server::Context) : Nil
      case ctx.request.path
      when "/healthz"
        ctx.response.content_type = "application/json"
        ctx.response.status = HTTP::Status::OK
        ctx.response.print({
          status:  "ok",
          node_id: @server.cluster.try(&.id),
          version: VERSION,
        }.to_json)
      when "/readyz"
        ctx.response.content_type = "application/json"
        if @server.closed? || @server.cluster.try { |cluster| !cluster.ready? }
          ctx.response.status = HTTP::Status::SERVICE_UNAVAILABLE
          ctx.response.print({status: @server.closed? ? "closing" : "loading"}.to_json)
        else
          ctx.response.status = HTTP::Status::OK
          ctx.response.print({
            status:      "ready",
            connections: @server.connection_count,
            slots:       @server.engine.router.slot_count,
          }.to_json)
        end
      when "/metrics"
        ctx.response.content_type = "text/plain; version=0.0.4; charset=utf-8"
        ctx.response.status = HTTP::Status::OK
        write_prometheus_metrics(ctx.response)
      else
        ctx.response.status = HTTP::Status::NOT_FOUND
        ctx.response.print("Not Found\n")
      end
    end

    private def write_prometheus_metrics(io : IO) : Nil
      snap = @server.metrics.snapshot
      pc = @server.engine.path_cache.stats

      metrics = @server.metrics
      engine = @server.engine
      io << "# HELP tremula_build_info Version of this server.\n# TYPE tremula_build_info gauge\n"
      io << "tremula_build_info{version=\"" << VERSION << "\",format=\"" << Storage::Format::CURRENT << "\"} 1\n"
      counter(io, "commands_total", "Commands processed.", snap["total_commands"].as(Int64))
      counter(io, "errors_total", "Commands that failed.", snap["total_errors"].as(Int64))
      samples(io, "command_errors_total", "counter", "Commands that failed, by error code.", "code", metrics.errors)
      gauge(io, "used_memory_bytes", "Memory used by the data and what belongs to it, estimated.", engine.total_used_bytes)
      gauge(io, "max_memory_bytes", "The limit for that, or 0.", engine.budget.limit)
      gauge(io, "heap_bytes", "Memory of the garbage collector. Long texts are elsewhere.", GC.stats.heap_size.to_i64)
      ProcessMemory.used.try { |bytes| gauge(io, "process_memory_bytes", "Memory that the process has for all it does.", bytes) }
      ProcessMemory.limit.try { |bytes| gauge(io, "process_memory_limit_bytes", "The system ends the process if it needs more.", bytes) }
      counter(io, "evicted_total", "Ownership roots deleted because the memory was full.", engine.evicted)
      gauge(io, "connections", "Active connections, including other nodes.", @server.connection_count)
      counter(io, "refused_connections_total", "Connections refused because there were too many.", metrics.refused.value)
      counter(io, "throttled_requests_total", "Requests that had to wait because their client had made too many.", metrics.throttled.value)
      gauge(io, "subscriptions", "Active push subscriptions.", @server.broker.subscription_count)
      counter(io, "dropped_push_events_total", "Push events dropped due to slow consumers.", @server.broker.dropped_events)
      @server.secrets.try do |secrets|
        gauge(io, "secrets_loaded_timestamp_seconds", "When the tokens and certificates in use were read.", secrets.loaded_at.to_unix)
        gauge(io, "secrets_failing", "Whether newer tokens or certificates can't be used because of a mistake.", secrets.failing? ? 1 : 0)
      end

      io << "# HELP tremula_command_duration_seconds Time that the server worked on commands, for one in 16. Waiting for confirmation isn't included.\n# TYPE tremula_command_duration_seconds histogram\n"
      metrics.durations.write(io, "tremula_command_duration_seconds")

      io << "# HELP tremula_path_cache_segment_hits_total Interned path segment hits.\n"
      io << "# TYPE tremula_path_cache_segment_hits_total counter\n"
      io << "tremula_path_cache_segment_hits_total " << pc["segment_hits"] << "\n"

      @server.cluster.try { |cluster| write_cluster_metrics(io, cluster) }
    end

    private def write_cluster_metrics(io : IO, cluster : Cluster::Node) : Nil
      manifest = cluster.manifest
      gauge(io, "cluster_nodes", "Number of nodes in the cluster.", manifest.nodes.size)
      gauge(io, "cluster_format", "Format that the cluster uses (see cluster.upgrade).", manifest.format)
      gauge(io, "cluster_upgradable", "Whether all nodes know a newer format than that.", manifest.nodes.each_value.min_of?(&.formats.end).try(&.>(manifest.format)) ? 1 : 0)
      gauge(io, "cluster_epoch", "Epoch of the cluster manifest in effect.", manifest.epoch)
      gauge(io, "cluster_lease_valid", "Whether this node may act as a primary.", cluster.leased? ? 1 : 0)

      io << "# HELP tremula_slots Slots on this node by role.\n# TYPE tremula_slots gauge\n"
      roles = cluster.slots.tally_by(&.role)
      Cluster::Slot::Role.each do |role|
        io << "tremula_slots{role=\"" << role.to_s.downcase << "\"} " << (roles[role]? || 0) << "\n"
      end

      led = cluster.slots.select(&.role.primary?)
      waiting = led.count { |slot| manifest.slots[slot.id].in_sync.size + 1 < manifest.replication_factor }
      gauge(io, "underreplicated_slots", "Slots of this primary with fewer in-sync copies than wanted.", waiting)
      gauge(io, "unreplicated_writes", "Writes of this primary that not all in-sync replicas have.", led.sum(0_i64) { |slot| slot.log.last_seq - slot.committed })
      gauge(io, "unsaved_writes", "Writes of this primary that are not in the object store.", led.sum(0_i64) { |slot| slot.log.last_seq - slot.stored })
      gauge(io, "held_writes", "Writes from clients of this node that wait to be confirmed.", cluster.held_writes)
      counter(io, "failovers_total", "Failed nodes that this one has replaced by others.", cluster.failovers)
      io << "# HELP tremula_write_confirmation_seconds Time until writes were confirmed, for one in 16.\n# TYPE tremula_write_confirmation_seconds histogram\n"
      @server.metrics.confirmations.write(io, "tremula_write_confirmation_seconds")
      write_store_metrics(io, cluster.storage)
      gauge(io, "log_bytes", "Memory for writes kept for replicas and the object store.", cluster.slots.sum(0_i64, &.log.bytes))
      counter(io, "salvaged_writes_total", "Writes from nodes that were cut off which this primary has made up for.", cluster.salvaged_writes)
      counter(io, "conflicting_writes_total", "Those of them that lost to a newer change, in part or as a whole.", cluster.conflicting_writes)
      counter(io, "abandoned_writes_total", "Writes that came back so late that it is unknown whether they were repeated. They were left out.", cluster.abandoned_writes)
      write_gate_metrics(io, cluster.gates)
      cluster.journal_healthy?.try do |healthy|
        gauge(io, "journal_healthy", "Whether writes can be kept on the local disk.", healthy ? 1 : 0)
        gauge(io, "journal_bytes", "Local disk space used by the journal.", cluster.journal_bytes)
      end
    end

    private def write_gate_metrics(io : IO, gates : Array(Objects::Gate)) : Nil
      return if gates.empty?
      {
        {"gate_asked_total", "How often gates were asked something.", gates.map(&.asked.get)},
        {"gate_refused_total", "What gates have refused, or would have with mode=enforce.", gates.map(&.refused.get)},
        {"gate_failed_total", "How often gates failed to decide, or weren't there.", gates.map(&.failed.get)},
        {"gate_unasked_total", "How often gates that decide about access weren't asked, because the request had no identity.", gates.map(&.unasked.get)},
      }.each do |name, help, counts|
        io << "# HELP tremula_" << name << ' ' << help << "\n# TYPE tremula_" << name << " counter\n"
        gates.each_with_index do |gate, i|
          io << "tremula_" << name << "{pattern=\"" << gate.pattern.text << "\",gate=\"" << gate.name.gsub(/["\\\n]/, '_') << "\",mode=\"" << (gate.report? ? "report" : "enforce")
          io << "\",digest=\"" << gate.digest << "\"} " << counts[i] << '\n'
        end
      end
    end

    private def write_store_metrics(io : IO, storage : Storage::ObjectStorage) : Nil
      io << "# HELP tremula_store_request_duration_seconds Time that requests to the object store took.\n# TYPE tremula_store_request_duration_seconds histogram\n"
      storage.durations.each do |operation, histogram|
        histogram.write(io, "tremula_store_request_duration_seconds", "operation=\"#{operation.to_s.downcase}\"")
      end
      failures = storage.failures
      counts = storage.durations.keys.to_h { |operation| {operation.to_s.downcase, failures[operation]? || 0_i64} }
      samples(io, "store_errors_total", "counter", "Requests to the object store that failed.", "operation", counts)
      counter(io, "store_repeated_requests_total", "Requests to the object store that were sent again because there was no answer yet.", storage.repeated_requests)
      gauge(io, "store_outage_seconds", "For how long the object store couldn't be reached, or 0.", storage.outage.total_seconds.round(3))
      counter(io, "store_damaged_objects_total", "Objects in the object store that were found to be damaged.", storage.damaged)
    end

    private def samples(io : IO, name : String, type : String, help : String, label : String, values : Hash(String, Int64)) : Nil
      io << "# HELP tremula_" << name << ' ' << help << "\n# TYPE tremula_" << name << ' ' << type << '\n'
      values.each { |key, value| io << "tremula_" << name << '{' << label << "=\"" << key << "\"} " << value << '\n' }
    end

    private def counter(io : IO, name : String, help : String, value : Int) : Nil
      io << "# HELP tremula_" << name << ' ' << help << "\n# TYPE tremula_" << name << " counter\n"
      io << "tremula_" << name << ' ' << value << '\n'
    end

    private def gauge(io : IO, name : String, help : String, value : Int | Float64) : Nil
      io << "# HELP tremula_" << name << ' ' << help << "\n# TYPE tremula_" << name << " gauge\n"
      io << "tremula_" << name << ' ' << value << '\n'
    end
  end
end
