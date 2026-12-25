require "http/server"
require "json"
require "log"
require "./server"
require "./version"

module TaskHive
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

      io << "# HELP taskhive_commands_total Total commands processed.\n"
      io << "# TYPE taskhive_commands_total counter\n"
      io << "taskhive_commands_total " << snap["total_commands"] << "\n"

      io << "# HELP taskhive_errors_total Total command errors.\n"
      io << "# TYPE taskhive_errors_total counter\n"
      io << "taskhive_errors_total " << snap["total_errors"] << "\n"

      io << "# HELP taskhive_used_memory_bytes Approximate memory used across all shards.\n"
      io << "# TYPE taskhive_used_memory_bytes gauge\n"
      io << "taskhive_used_memory_bytes " << @server.engine.total_used_bytes << "\n"

      io << "# HELP taskhive_connections Active client connections.\n"
      io << "# TYPE taskhive_connections gauge\n"
      io << "taskhive_connections " << @server.connection_count << "\n"

      io << "# HELP taskhive_subscriptions Active push subscriptions.\n"
      io << "# TYPE taskhive_subscriptions gauge\n"
      io << "taskhive_subscriptions " << @server.broker.subscription_count << "\n"

      io << "# HELP taskhive_dropped_push_events_total Push events dropped due to slow consumers.\n"
      io << "# TYPE taskhive_dropped_push_events_total counter\n"
      io << "taskhive_dropped_push_events_total " << @server.broker.dropped_events << "\n"

      io << "# HELP taskhive_latency_microseconds Command latency percentiles in microseconds.\n"
      io << "# TYPE taskhive_latency_microseconds gauge\n"
      io << "taskhive_latency_microseconds{quantile=\"0.5\"} " << snap["latency_p50_us"] << "\n"
      io << "taskhive_latency_microseconds{quantile=\"0.95\"} " << snap["latency_p95_us"] << "\n"
      io << "taskhive_latency_microseconds{quantile=\"0.99\"} " << snap["latency_p99_us"] << "\n"

      io << "# HELP taskhive_path_cache_segment_hits_total Interned path segment hits.\n"
      io << "# TYPE taskhive_path_cache_segment_hits_total counter\n"
      io << "taskhive_path_cache_segment_hits_total " << pc["segment_hits"] << "\n"

      @server.cluster.try { |cluster| write_cluster_metrics(io, cluster) }
    end

    private def write_cluster_metrics(io : IO, cluster : Cluster::Node) : Nil
      manifest = cluster.manifest
      gauge(io, "cluster_nodes", "Number of nodes in the cluster.", manifest.nodes.size)
      gauge(io, "cluster_epoch", "Epoch of the cluster manifest in effect.", manifest.epoch)
      gauge(io, "cluster_lease_valid", "Whether this node may act as a primary.", cluster.leased? ? 1 : 0)

      io << "# HELP taskhive_slots Slots on this node by role.\n# TYPE taskhive_slots gauge\n"
      roles = cluster.slots.tally_by(&.role)
      Cluster::Slot::Role.each do |role|
        io << "taskhive_slots{role=\"" << role.to_s.downcase << "\"} " << (roles[role]? || 0) << "\n"
      end

      led = cluster.slots.select(&.role.primary?)
      waiting = led.count { |slot| manifest.slots[slot.id].in_sync.size + 1 < manifest.replication_factor }
      gauge(io, "underreplicated_slots", "Slots of this primary with fewer in-sync copies than wanted.", waiting)
      gauge(io, "unreplicated_writes", "Writes of this primary that not all in-sync replicas have.", led.sum(0_i64) { |slot| slot.log.last_seq - slot.committed })
      gauge(io, "unsaved_writes", "Writes of this primary that are not in the object store.", led.sum(0_i64) { |slot| slot.log.last_seq - slot.stored })
      gauge(io, "log_bytes", "Memory for writes kept for replicas and the object store.", cluster.slots.sum(0_i64, &.log.bytes))
      counter(io, "salvaged_writes_total", "Writes from nodes that were cut off which this primary has made up for.", cluster.salvaged_writes)
      counter(io, "conflicting_writes_total", "Those of them that lost to a newer change, in part or as a whole.", cluster.conflicting_writes)
      counter(io, "abandoned_writes_total", "Writes that came back so late that it is unknown whether they were repeated. They were left out.", cluster.abandoned_writes)
      cluster.journal_healthy?.try do |healthy|
        gauge(io, "journal_healthy", "Whether writes can be kept on the local disk.", healthy ? 1 : 0)
        gauge(io, "journal_bytes", "Local disk space used by the journal.", cluster.journal_bytes)
      end
    end

    private def counter(io : IO, name : String, help : String, value : Int) : Nil
      io << "# HELP taskhive_" << name << ' ' << help << "\n# TYPE taskhive_" << name << " counter\n"
      io << "taskhive_" << name << ' ' << value << '\n'
    end

    private def gauge(io : IO, name : String, help : String, value : Int) : Nil
      io << "# HELP taskhive_" << name << ' ' << help << "\n# TYPE taskhive_" << name << " gauge\n"
      io << "taskhive_" << name << ' ' << value << '\n'
    end
  end
end
