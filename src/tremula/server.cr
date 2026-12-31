require "sync"
require "socket"
require "openssl"
require "concurrent-tls"
require "log"
{% if flag?(:execution_context) %}
  require "fiber/execution_context"
{% end %}
require "./engine"
require "./pubsub"
require "./metrics"
require "./security/auth"
require "./security/rate_limiter"
require "./commands/dispatcher"
require "./cluster/routing"
require "tremula/wire/frame"
require "tremula/wire/codec"

module Tremula
  class Server
    Log = ::Log.for(self)

    DEFAULT_PORT = 7420

    SUBSCRIBE_OPS = Set{"stream.follow", "watch", "live_query"}

    getter engine : Engine
    getter broker : SubscriptionBroker
    getter dispatcher : Commands::Dispatcher
    # Nil if there is no object store, in which case the data is only in this process.
    getter cluster : Cluster::Node?
    getter auth : Security::AuthManager
    getter metrics : MetricsCollector
    # Whether the server is stopping or has stopped. Until it has left the cluster, the other
    # nodes still get answers.
    getter? closed : Bool = false
    getter? stopped : Bool = false

    @socket : Socket
    @tls_context : OpenSSL::SSL::Context::Server?
    @workers : Int32
    @max_connections : Int32
    @limiter : Security::RateLimiter?
    # The largest request that is accepted from clients.
    getter max_request_bytes : Int32
    @idle_timeout : Time::Span?
    {% if flag?(:execution_context) %}
      @worker_ctx : Fiber::ExecutionContext::Parallel? = nil
    {% end %}
    @connections = Set(ClientConnection).new
    @connections_mutex = Sync::Mutex.new
    @next_conn_id : Atomic(UInt64) = Atomic(UInt64).new(0_u64)
    @expiry_interval : Time::Span

    # With `storage`, the server is a node of the cluster that uses the same storage, and
    # `engine` has to have as many slots as that. By default, it is made to fit.
    def self.new(
      host : String = "127.0.0.1",
      port : Int32 = DEFAULT_PORT,
      engine : Engine? = nil,
      expiry_interval : Time::Span = 100.milliseconds,
      storage : Storage::ObjectStorage? = nil,
      settings : Cluster::Settings = Cluster::Settings.new,
      node_name : String? = nil,
      advertise_host : String? = nil,
      advertise_port : Int32? = nil,
      auth : Security::AuthManager = Security::AuthManager.new,
      tls_context : OpenSSL::SSL::Context::Server? = nil,
      workers : Int32 = System.cpu_count.to_i32,
      peer_tls : Bool | OpenSSL::SSL::Context::Client = false,
      max_connections : Int32 = 0,
      idle_timeout : Time::Span? = nil,
      max_requests_per_second : Int32 = 0,
      max_request_bytes : Int32 = Wire::MAX_FRAME_BYTES,
      peer_secrets : Array(String)? = nil,
    )
      socket = TCPServer.new(host, port, backlog: 512)
      port = socket.local_address.port # resolves port 0
      control = storage.try { |store| Cluster::Control.open(store, settings) }
      engine ||= control ? Engine.new(shard_count: control.manifest.slot_count, default_depth: control.manifest.default_depth) : Engine.new

      new(
        socket: socket,
        engine: engine,
        expiry_interval: expiry_interval,
        auth: auth,
        tls_context: tls_context,
        workers: workers,
        max_connections: max_connections,
        idle_timeout: idle_timeout,
        max_requests_per_second: max_requests_per_second,
        max_request_bytes: max_request_bytes
      ) do |broker|
        next unless storage && control
        auth.peer_secrets = secrets = Server.resolve(peer_secrets, control.manifest)
        address = advertise_host || (host.in?("0.0.0.0", "::") ? System.hostname : host)
        Cluster::Node.new(
          engine: engine, broker: broker, storage: storage, control: control, settings: settings,
          name: node_name || "#{address}:#{advertise_port || port}", host: address, port: advertise_port || port, tls: peer_tls, peer_secret: secrets.first
        )
      end
    end

    # What nodes authenticate with: these secrets, or by default the one in the manifest.
    protected def self.resolve(secrets : Array(String)?, manifest : Cluster::Manifest) : Array(String)
      return [manifest.secret] unless secrets
      secrets.map { |secret| secret == Secrets::IN_STORE ? manifest.secret : secret }
    end

    # Uses other tokens and certificates from now on. Clients whose token is gone, or has other
    # permissions, lose their connection.
    def use(secrets : Secrets) : Nil
      @tls_context = secrets.tls_context
      if cluster = @cluster
        @auth.peer_secrets = own = Server.resolve(secrets.peer_secrets, cluster.manifest)
        cluster.peer_access(own.first, secrets.peer_tls)
      end
      @connections_mutex.synchronize { @connections.select(&.outdated?(@auth)) }.each(&.close_socket)
    end

    # Set if there are files with tokens or certificates.
    property secrets : Secrets?

    def self.unix(
      path : String,
      engine : Engine = Engine.new,
      expiry_interval : Time::Span = 100.milliseconds,
      auth : Security::AuthManager = Security::AuthManager.new,
    )
      new(socket: UNIXServer.new(path, backlog: 512), engine: engine, expiry_interval: expiry_interval, auth: auth) { nil }
    end

    protected def initialize(
      @socket : Socket,
      @engine : Engine,
      @expiry_interval : Time::Span,
      @auth : Security::AuthManager,
      @tls_context : OpenSSL::SSL::Context::Server? = nil,
      @workers : Int32 = System.cpu_count.to_i32,
      @max_connections : Int32 = 0,
      @idle_timeout : Time::Span? = nil,
      max_requests_per_second : Int32 = 0,
      @max_request_bytes : Int32 = Wire::MAX_FRAME_BYTES,
      & : SubscriptionBroker -> Cluster::Node?
    )
      {% if flag?(:execution_context) %}
        w = Math.max(1, @workers)
        @worker_ctx = Fiber::ExecutionContext::Parallel.new("tremula-workers", maximum: w) if w > 1
      {% end %}
      @limiter = Security::RateLimiter.new(max_requests_per_second) if max_requests_per_second > 0
      @broker = broker = SubscriptionBroker.new
      @metrics = MetricsCollector.new
      @dispatcher = Commands::Dispatcher.new(@engine, broker)
      @cluster = yield broker
      @cluster.try(&.on_give_up = ->(ex : Storage::FormatError) do
        @failure = ex
        # This is called by a part of what is going to be stopped.
        Cluster::Background.start("tremula stop") { abort }
      end)
    end

    # Why it has stopped by itself.
    getter failure : Storage::FormatError?

    # The port this listens on, or nil for a Unix socket.
    def port : Int32?
      @socket.as?(TCPServer).try(&.local_address.port)
    end

    # Joins the cluster, if there is one, and serves clients until `close` is called.
    def start : Nil
      FastClock.start!
      if cluster = @cluster
        cluster.start
      else
        spawn expire_loop
      end
      limit = @engine.budget.limit
      spawn collect_garbage(ProcessMemory.allowance(limit)) if limit > 0

      Log.info do
        "Tremula v#{VERSION} listening on #{@socket.is_a?(TCPServer) ? "port #{port}" : "a Unix socket"}#{" with TLS" if @tls_context}" \
        "#{" with ACLs" if @auth.enabled?} (wire protocol #{Wire::PROTOCOL_VERSION}, #{@engine.router.slot_count} slots)"
      end

      while !@stopped
        client = begin
          @socket.accept?
        rescue ex : IO::Error
          break if @stopped
          raise ex if @socket.closed?
          accept_failed(ex)
          sleep 50.milliseconds
          next
        end
        break unless client

        # Other nodes are still let in then, or a crowd of clients could make this one look dead.
        surplus = @max_connections > 0 && client_count >= @max_connections
        if surplus && connection_count >= @max_connections + RESERVE
          refused
          client.close rescue nil
          next
        end

        if client.is_a?(TCPSocket)
          client.sync = false
          client.write_timeout = 5.seconds
          client.read_timeout = @idle_timeout if @idle_timeout
          client.tcp_nodelay = true
          client.tcp_keepalive_idle = 30
          client.tcp_keepalive_interval = 300
          client.tcp_keepalive_count = 3
        end

        spawn_connection(client, surplus)
      end
      raise Error.new("Accept loop ended unexpectedly") unless @stopped
    end

    # How many more connections than `max_connections` can wait to say who they are.
    RESERVE = 256
    # Maximum concurrent unauthenticated connections from a single address.
    MAX_UNAUTH_PER_ADDRESS = 64

    @auth_limiter = Security::RateLimiter.new(10)
    @accept_error_at : Time::Instant?

    private def accept_failed(ex : IO::Error) : Nil
      now = Time.instant
      return if (last = @accept_error_at) && now - last < 5.seconds
      @accept_error_at = now
      Log.error { "Accept failed: #{ex.message}" }
    end

    private def refused : Nil
      @metrics.refused.increment
      now = Time.instant
      return if (last = @refused_at) && now - last < 10.seconds
      @refused_at = now
      Log.warn { "There are #{@max_connections} clients already. More are refused" }
    end

    @refused_at : Time::Instant?

    private def spawn_connection(client : Socket, surplus : Bool) : Nil
      {% if flag?(:execution_context) %}
        if ctx = @worker_ctx
          ctx.spawn { serve(client, surplus) }
          return
        end
      {% end %}
      spawn { serve(client, surplus) }
    end

    HANDSHAKE_TIMEOUT = 10.seconds

    private def serve(client : Socket, surplus : Bool) : Nil
      io : IO = client
      if tls_context = @tls_context
        # This waits for the client, so it must not hold up the others.
        client.read_timeout = HANDSHAKE_TIMEOUT
        begin
          io = TLSSocket.server(client, tls_context)
        rescue ex
          Log.warn { "TLS handshake failed: #{ex.message}" }
          client.close rescue nil
          return
        end
        client.read_timeout = @idle_timeout
      end
      address = address_of(client)
      connection = ClientConnection.new(@next_conn_id.add(1_u64) + 1_u64, io, self, address)
      connection.surplus = surplus
      if surplus || @auth.enabled?
        # Nobody can take up a place without saying who they are.
        client.read_timeout = HANDSHAKE_TIMEOUT
        connection.auth_deadline = Time.instant + HANDSHAKE_TIMEOUT
        connection.set_read_timeout = ->(span : Time::Span) { client.read_timeout = span; nil }
        connection.on_auth = -> do
          connection.auth_deadline = nil
          client.read_timeout = @idle_timeout
          nil
        end
      end
      # Without tokens, the address is all there is to tell clients apart.
      # Before authentication, apply the per-address limit as well.
      rate_key = @auth.enabled? ? "unauth:#{address}" : address
      connection.set_allowance(@limiter.try(&.acquire(rate_key)))
      accepted = @connections_mutex.synchronize do
        if (surplus || @auth.enabled?) && !address.empty?
          unauth = @connections.count { |c| c.auth_token.nil? && c.address == address }
          if unauth >= MAX_UNAUTH_PER_ADDRESS
            false
          else
            @connections << connection
            true
          end
        else
          @connections << connection
          true
        end
      end
      unless accepted
        connection.set_allowance(nil)
        refused
        client.close rescue nil
        return
      end
      connection.run
    end

    private def address_of(client : Socket) : String
      client.as?(TCPSocket).try(&.remote_address.address) || ""
    rescue Socket::Error
      ""
    end

    # Refuses a request without looking at it.
    def refuse(error : Wire::TooLargeError, connection : ClientConnection) : Nil
      @metrics.record_error(error.code)
      connection.write_error(error.header.id, error) unless error.header.flags.no_reply?
    end

    # Executes one request frame. Raises `Wire::ProtocolError` for frames that a client
    # must not send; the connection is closed in that case.
    def handle(frame : Wire::Frame, connection : ClientConnection, flush : Bool = true) : Nil
      raise Wire::ProtocolError.new("Expected a Request frame, got #{frame.type}") unless frame.type.request?
      reply = !frame.flags.no_reply?
      if reply == (frame.id == Wire::CONNECTION_ID)
        raise Wire::ProtocolError.new("Id 0 is for NO_REPLY requests, and only for those")
      end

      sample_metrics = @metrics.tick_and_should_sample?(connection.id)
      start_t = sample_metrics ? Time.instant : nil
      op_name = "unknown"

      begin
        raw = Wire::Codec.decode_raw_request(frame.payload)
        op_name = Commands::Schema::OPS.has_key?(raw.op) ? raw.op : "unknown" if sample_metrics
        return if try_fast_path(raw, frame, connection, flush)

        raw_payload = if @cluster && raw.opts.nil? && Commands::Schema::WRITES.includes?(raw.op) &&
                         (raw.path_kind != Wire::RawRequest::PathKind::Binary || !raw.path_bytes.try { |pb| ClientConnection.handle_bytes?(pb) })
                        frame.payload.dup
                      end
        request = raw.to_request(raw_payload)
        reject_surplus(request, connection) if connection.surplus?
        request = identify(request, connection)
        Commands::Schema.validate!(request)
        if request.op != "path.prepare"
          request = resolve_plan_request(request, connection)
        end
        authorize!(request, frame, connection)

        if SUBSCRIBE_OPS.includes?(request.op)
          raise ClientError.new("BADREQUEST", "#{request.op} needs a reply") unless reply
          subscribe(frame, request, connection)
          return
        end

        response = execute(request, frame, connection)
        if response.is_a?(Cluster::Deferred)
          reply_later(frame.id, response, connection, reply, start_t)
          # Earlier replies may have been held back, but this one can take a while.
          connection.flush if flush && reply
        elsif response.is_a?(ClientError)
          @metrics.record_error(response.code)
          connection.write_error(frame.id, response, flush: flush) if reply
        elsif reply
          connection.write_value(frame.id, response, flush: flush)
        end
      rescue ex : IO::Error
        raise ex
      rescue ex : Exception
        error = ex.as?(ClientError) || ClientError.new("ERR", ex.message || ex.class.name)
        @metrics.record_error(error.code)
        connection.write_error(frame.id, error, flush: flush || error.code == "BUSY") if reply
        connection.close_socket if error.code == "BUSY"
      ensure
        if st = start_t
          @metrics.record_sample(op_name || "unknown", Time.instant - st)
        end
      end

      # Earlier replies may have been held back for this frame to flush.
      connection.flush if flush && !reply
    end

    # Larger identities would take more than what they are for.
    MAX_IDENTITY_BYTES = 8 * 1024

    # Notes who has made the request. Other nodes say on whose behalf they send it, which nobody else can. If they
    # don't, nobody knows (`Caller::UNKNOWN`). It is never taken for the application then.
    private def identify(request : Wire::Request, connection : ClientConnection) : Wire::Request
      token = connection.auth_token
      opts = request.opts
      if token.try(&.peer?)
        return request unless opts && (stated = opts[Wire::Request::Caller::OPTION]?)
        return without_option(request, opts, Wire::Request::Caller::OPTION).by(Wire::Request::Caller.from_value(stated))
      end
      return request.by(token.try(&.caller) || Wire::Request::Caller.application) unless opts && opts.has_key?(Wire::Request::IDENTITY)

      identity = opts[Wire::Request::IDENTITY]
      # Without this, an application that doesn't know who somebody is would let them do everything.
      raise ClientError.new("BADREQUEST", "identity can't be null. Without it, a request is from the application itself") if identity.nil?
      if Wire::Codec.encode_value(identity).size > MAX_IDENTITY_BYTES
        raise ClientError.new("BADREQUEST", "identity can't have more than #{MAX_IDENTITY_BYTES} bytes")
      end
      without_option(request, opts, Wire::Request::IDENTITY).by(Wire::Request::Caller.user(identity, token.try(&.name)))
    end

    private def without_option(request : Wire::Request, opts : Hash(String, Value), name : String) : Wire::Request
      opts = opts.reject(name)
      Wire::Request.new(request.op, request.path, request.value, opts.empty? ? nil : opts, request.plan_bytes)
    end

    # Replies once the response is there, without holding up the requests that follow.
    private def reply_later(id : UInt16, response : Cluster::Deferred, connection : ClientConnection, wanted : Bool, started : Time::Instant?) : Nil
      connection.expect_reply
      response.start do |result|
        if result.is_a?(ClientError)
          @metrics.record_error(result.code)
        elsif started
          @metrics.confirmations.add(Time.instant - started)
        end
        connection.deliver(id, result, wanted)
      end
    end

    # Zero-allocation fast path for dotted text or KEY_ONLY binary IR GET, EXISTS,
    # INCR, DEL, scalar SET, and STREAM.ADD, without options, and so without an identity.
    # Supports ACL-enabled servers via zero-alloc prefix checks.
    private def try_fast_path(raw : Wire::RawRequest, frame : Wire::Frame, connection : ClientConnection, flush : Bool) : Bool
      return false if connection.surplus? || frame.flags.no_reply? || raw.opts
      return false if frame.flags.forwarded? && !connection.auth_token.try(&.peer?)
      op = raw.op
      is_read = op == "get" || op == "exists"
      is_write = op == "incr" || op == "set" || op == "del" || op == "stream.add"
      return false unless is_read || is_write
      return false if raw.has_stream_opts? && op != "stream.add"

      if is_read || op == "del"
        return false if raw.has_value?
      elsif op == "incr"
        return false unless raw.raw_value_bytes.nil? && raw.raw_cbor_value.nil? && (raw.value.nil? || raw.value.is_a?(Int64))
      elsif op == "stream.add"
        return false if raw.value.nil?
      else # set
        return false unless raw.raw_value_bytes || raw.raw_cbor_value || raw.value.is_a?(Int64 | Float64 | Bool | Time)
      end

      path = raw.path_bytes || return false
      dp = case raw.path_kind
           when .text?   then DottedPath.try_parse(path)
           when .binary? then Pathological::EncodedPath.try_parse(path)
           end
      return false unless dp

      if @auth.enabled?
        token = connection.auth_token || return false
        perm = is_write ? Security::Permission::Write : Security::Permission::Read
        return false unless token.allows_dotted?(perm, dp)
      end

      if cluster = @cluster
        return false if connection.session.waiting?
        # Another node would have to say who it is from.
        known = !connection.auth_token.try(&.peer?)
        if op == "get"
          slot, depth = cluster.local_route(dp) || return false
          return connection.write_encoded_get(frame.id, flush) do |io|
            cluster.with_readable(slot, dp, known) { slot.shard.get_dotted_encoded_unlocked(dp, depth, io, FastClock.now) }
          end
        elsif op == "exists"
          slot, depth = cluster.local_route(dp) || return false
          found = false
          ok = cluster.with_readable(slot, dp, known) { found = slot.shard.exists_dotted_unlocked?(dp, depth, FastClock.now) }
          return false unless ok
          connection.write_value(frame.id, found, flush: flush)
          return true
        elsif is_write && !frame.flags.forwarded? && @engine.indexes.empty? && @broker.subscription_count == 0 && @engine.budget.limit == 0
          handled, response = cluster.try_write_dotted_eventual(dp, raw, frame.payload, connection.session)
          return false unless handled
          if response.is_a?(ClientError)
            @metrics.record_error(response.code)
            connection.write_error(frame.id, response, flush: flush)
          else
            connection.write_value(frame.id, response, flush: flush)
          end
          return true
        else
          return false
        end
      end

      slot_id, depth = @engine.router.route_dotted(dp) || return false
      shard = @engine.shards[slot_id]
      if op == "get"
        return connection.write_encoded_get(frame.id, flush) do |io|
          shard.get_dotted_encoded(dp, depth, io, FastClock.now)
          true
        end
      elsif op == "exists"
        connection.write_value(frame.id, shard.exists_dotted?(dp, depth, FastClock.now), flush: flush)
        return true
      end

      # Write fast path (standalone, no indexes/subscriptions/eviction budget)
      return false unless @engine.indexes.empty? && @broker.subscription_count == 0 && @engine.budget.limit == 0
      now = FastClock.now
      case op
      when "incr"
        delta = raw.value.as?(Int64) || 1_i64
        connection.write_value(frame.id, shard.incr_by_dotted(dp, depth, delta, now), flush: flush)
      when "set"
        ok = if rv = raw.raw_value_bytes
               shard.set_dotted_raw(dp, depth, rv, raw.raw_value_is_string?, now)
             elsif cbor = raw.raw_cbor_value
               shard.set_dotted_cbor(dp, depth, cbor, now)
             else
               shard.set_dotted(dp, depth, raw.value, now)
             end
        connection.write_value(frame.id, ok, flush: flush)
      when "del"
        connection.write_value(frame.id, shard.delete_dotted(dp, now), flush: flush)
      when "stream.add"
        entry = shard.stream_add_dotted(dp, depth, raw.value, max_len: raw.stream_max_len, max_age_ms: raw.stream_max_age_ms, now: now)
        connection.write_stream_id(frame.id, entry.id, flush: flush)
      end
      true
    end

    # Resolves a binary Path IR (`"PI"`) or prepared handle (`"PH"`) and optional
    # `"params"` array into bound segments and canonical path string (skipped for
    # standalone segment-aware reads).
    private def resolve_plan_request(request : Wire::Request, connection : ClientConnection) : Wire::Request
      pb = request.plan_bytes
      if pb.nil?
        if request.opts.try(&.["params"]?)
          raise ClientError.new("BADREQUEST", "params option requires a binary path plan or prepared handle")
        end
        return request
      end

      plan = decode_plan_or_handle(pb, connection)
      params = extract_plan_params(request.opts)
      segments = begin
        plan.bind(params)
      rescue ex : Pathological::InvalidPathError
        raise InvalidPathError.new(ex.message || "Invalid path parameters")
      end

      if segments.size > Paths::MAX_SEGMENTS
        raise InvalidPathError.new("Path has #{segments.size} segments, the limit is #{Paths::MAX_SEGMENTS}")
      end

      if @cluster.nil? && request.op.in?("get", "exists", "type")
        return Wire::Request.new(
          op: request.op,
          value: request.value,
          opts: request.opts,
          resolved_segments: segments,
        ).by(request.caller)
      end

      canonical = Pathological::Plan.from_segments(segments).to_s
      canonical = "." if canonical.empty?
      # Materialize connection-scoped handles to stateless binary IR so cluster forwarding works across nodes.
      stateless_bytes = ClientConnection.handle_bytes?(pb) ? plan.to_bytes : pb
      Wire::Request.new(
        op: request.op,
        path: canonical,
        value: request.value,
        opts: request.opts,
        plan_bytes: stateless_bytes,
        resolved_segments: segments,
      ).by(request.caller)
    end

    private def decode_plan_or_handle(bytes : Bytes, connection : ClientConnection) : Pathological::Plan
      if ClientConnection.handle_bytes?(bytes)
        connection.lookup_plan(bytes) || raise ClientError.new("UNKNOWNPLAN", "Unknown prepared path handle")
      else
        begin
          @engine.plan_cache.decode(bytes)
        rescue ex : Pathological::InvalidPathError
          raise InvalidPathError.new(ex.message || "Invalid binary path plan")
        end
      end
    end

    private def extract_plan_params(opts : Hash(String, Value)?) : Array(Pathological::ParamValue)
      raw = opts.try(&.["params"]?).as?(Array(Value))
      return Array(Pathological::ParamValue).new unless raw
      params = Array(Pathological::ParamValue).new(raw.size)
      raw.each do |v|
        case v
        when String, Int64, Float64, Bool, Nil
          params << v
        else
          raise ClientError.new("BADREQUEST", "Plan parameter must be text, int, float, bool, or null, got #{v.class}")
        end
      end
      params
    end

    private def handle_path_prepare(request : Wire::Request, connection : ClientConnection) : Bytes
      plan = if pb = request.plan_bytes
               decode_plan_or_handle(pb, connection)
             elsif p = request.path
               begin
                 Pathological::Plan.compile(p, max_segments: Paths::MAX_SEGMENTS)
               rescue ex : Pathological::InvalidPathError
                 raise InvalidPathError.new(ex.message || "Invalid path: #{p.inspect}")
               end
             else
               raise ClientError.new("BADREQUEST", "path.prepare requires a path")
             end
      connection.prepare_plan(plan)
    end

    # Ends the connection unless it turns out to be from another node.
    private def reject_surplus(request : Wire::Request, connection : ClientConnection) : Nil
      return if connection.auth_token.try(&.peer?)
      if request.op == "auth"
        secret = request.value.as?(String)
        return if secret && @auth.authenticate(secret).try(&.peer?)
      end
      refused
      raise ClientError.new("BUSY", "This server has as many clients as it is allowed to have")
    end

    private def authorize!(request : Wire::Request, frame : Wire::Frame, connection : ClientConnection) : Nil
      return unless @auth.enabled? || @cluster || request.caller.user?
      # Skipping cluster routing is reserved for peers.
      @auth.authorize!(connection.auth_token, "cluster.forward", nil) if frame.flags.forwarded?
      Commands::Schema.each_access(request) do |op, path|
        segs = (op == request.op && path == request.path) ? request.resolved_segments : nil
        @auth.authorize!(connection.auth_token, op, path, segs)
        # What its token may do doesn't matter then.
        if request.caller.user? && !connection.auth_token.try(&.peer?) && @auth.administers?(op)
          raise ClientError.new("NOPERM", "Only the application itself may do #{op}, without an identity")
        end
      end
    end

    private def execute(request : Wire::Request, frame : Wire::Frame, connection : ClientConnection) : Commands::Response | Cluster::Deferred
      case request.op
      when "auth"
        token = authenticate!(request.value.as(String), connection)
        Hash(String, Value){"authenticated" => true, "name" => token.name}
      when "path.prepare"
        handle_path_prepare(request, connection)
      when "hello"
        if secret = request.opts.try(&.["token"]?).as?(String)
          authenticate!(secret, connection)
        end
        @dispatcher.execute(request)
      when "metrics"
        snap = @metrics.snapshot
        snap["used_memory"] = @engine.total_used_bytes
        snap["subscriptions"] = @broker.subscription_count.to_i64
        @cluster.try do |cluster|
          snap["held_writes"] = cluster.held_writes.to_i64
          snap["salvaged_writes"] = cluster.salvaged_writes
          snap["conflicting_writes"] = cluster.conflicting_writes
          snap["abandoned_writes"] = cluster.abandoned_writes
          snap["journal_healthy"] = cluster.journal_healthy?
        end
        snap["path_cache"] = @engine.path_cache.stats
        gates = @cluster.try(&.gates)
        snap["gates"] = gates.map(&.to_value.as(Value)) unless gates.nil? || gates.empty?
        snap
      when "unsubscribe"
        id = request.value.as(Int64)
        0 < id <= UInt16::MAX && connection.cancel_subscription(id.to_u16)
      else
        if cluster = @cluster
          cluster.execute(request, forwarded: frame.flags.forwarded?, session: connection.session)
        else
          execute_alone(request)
        end
      end
    end

    # Without a cluster, there is only one copy of the data.
    private def execute_alone(request : Wire::Request) : Commands::Response
      if request.opts.try(&.["write_id"]?)
        raise ClientError.new("ERR", "This server is not part of a cluster, so it can't recognise repeated writes. Nothing was changed.")
      end
      if name = request.opts.try(&.["consistency"]?).as?(String)
        if Commands::Schema.writes?(request)
          case Cluster::Consistency.for_write(name)
          when .replicated? then raise ClientError.new("NOREPLICAS", "This server has no replicas. Nothing was changed.")
          when .durable?    then raise ClientError.new("ERR", "This server has no object store. Nothing was changed.")
          end
        else
          Cluster::Consistency.for_read(name)
        end
      end
      if request.op.starts_with?("cluster.") || request.op.starts_with?("replica.") || request.op.starts_with?("plugin.")
        raise ClientError.new("ERR", "This server is not part of a cluster")
      end
      @dispatcher.execute(request)
    end

    private def authenticate!(secret : String, connection : ClientConnection) : Security::AuthToken
      token = @auth.authenticate(secret)
      if token.nil? || !@auth.current?(token)
        wait = @auth_limiter.for(connection.address).take(0)
        sleep wait if wait > Time::Span.zero
        raise ClientError.new("NOAUTH", "Invalid authentication token")
      end
      connection.auth_token = token
      # It may have been replaced in the meantime.
      unless @auth.current?(token)
        connection.auth_token = nil
        raise ClientError.new("NOAUTH", "Invalid authentication token")
      end
      connection.set_allowance(token.peer? ? nil : @limiter.try(&.acquire(token.digest)))
      connection.surplus = false if token.peer?
      connection.on_auth.try(&.call)
      token
    end

    def unregister(connection : ClientConnection) : Nil
      connection.set_allowance(nil)
      connection.cancel_all_subscriptions
      @broker.unsubscribe_connection(connection.id)
      @connections_mutex.synchronize { @connections.delete(connection) }
    end

    def connection_count : Int32
      @connections_mutex.synchronize { @connections.size }
    end

    # Without the connections of other nodes.
    private def client_count : Int32
      @connections_mutex.synchronize { @connections.count { |connection| !connection.auth_token.try(&.peer?) } }
    end

    private def collect_garbage(allowance : Int64) : Nil
      until @closed
        sleep 50.milliseconds
        ProcessMemory.tidy(allowance)
      end
    end

    def close : Nil
      return if @closed
      @closed = true
      # Others can take over at once if this node says goodbye.
      @cluster.try(&.close)
      @stopped = true
      settle
      disconnect
    end

    # Gives the replies to what has been done the time to leave.
    private def settle : Nil
      deadline = Time.instant + 1.second
      while Time.instant < deadline && @connections_mutex.synchronize { @connections.any?(&.expects_replies?) }
        sleep 1.millisecond
      end
    end

    # Stops at once, as if the process had been killed.
    def abort : Nil
      return if @closed
      @closed = @stopped = true
      @cluster.try(&.abort)
      disconnect
    end

    private def disconnect : Nil
      @connections_mutex.synchronize do
        @connections.each do |conn|
          conn.close_socket
          conn.cancel_all_subscriptions
        end
        @connections.clear
      end

      @socket.close rescue nil
    end

    # Subscriptions are identified by the id of the request that opened them. Frames
    # with that id are always sent in this order: Response, history (or the initial
    # value), then live events. Live events queue behind `gate` until it opens.
    private def subscribe(frame : Wire::Frame, request : Wire::Request, connection : ClientConnection) : Nil
      path = request.path || "."
      following = connection.reserve_subscription(frame.id)
      gate = Channel(Nil).new

      begin
        # Changes are announced by the node that makes them.
        source = request.op == "live_query" ? derive_watch_prefix(path) : path
        forwarded = frame.flags.forwarded?
        remote = @cluster.try { |cluster| forwarded ? cluster.followed_node(request) : cluster.remote_primary(source) }
        if remote
          relay_subscription(following, remote, request, connection, forwarded)
        else
          others = forwarded ? nil : @cluster.try(&.other_primaries(source))
          others ||= Array(Cluster::NodeInfo).new
          case request.op
          when "stream.follow" then follow_stream(following, path, request, connection, gate)
          when "live_query"    then follow_query(following, path, source, connection, gate, others, request.caller)
          else                      watch_subtree(following, path, connection, gate, others, request.caller)
          end
        end
      rescue ex
        connection.cancel_subscription(frame.id)
        raise ex
      ensure
        gate.close
      end
    end

    private def follow_stream(following : ClientConnection::Following, path : String, request : Wire::Request, connection : ClientConnection, gate : Channel(Nil)) : Nil
      after = request.opts.try(&.["after"]?).as?(String) || "$"
      replayed_to : Data::StreamId? = nil

      sub_id = @broker.subscribe_stream(path, connection.id) do |event|
        gate.receive?
        next if following.ended?
        # An entry added while history was being read is in both.
        if (last = replayed_to) && (entry_id = event.as(Hash(String, Value))["id"]?.as?(String))
          next if Data::StreamId.parse(entry_id) <= last
        end
        @cluster.try(&.check_entry(path, event, request.caller))
        connection.write_push(following, event)
      rescue ex : Cluster::Slot::Ended
        # A stream with gaps would be worse than one that ends.
        connection.write_push(following, SubscriptionBroker.closed_event("stream", path, ex.reason))
      end
      connection.on_cancel(following) { @broker.unsubscribe(sub_id) }

      from = Data::StreamId.parse(after) unless after == "$"
      history = if cluster = @cluster
                  cluster.follow_stream(path, from, request.caller)
                else
                  from ? @engine.stream_after(path, from) : Array(Data::StreamEntry).new
                end
      replayed_to = history.last?.try(&.id)

      connection.write_value(following.id, Hash(String, Value){"path" => path})
      history.each do |entry|
        connection.write_push(following, Hash(String, Value){
          "kind"    => "stream",
          "event"   => "entry",
          "path"    => path,
          "id"      => entry.id.to_s,
          "payload" => entry.payload,
        })
      end
    end

    private def watch_subtree(following : ClientConnection::Following, path : String, connection : ClientConnection, gate : Channel(Nil), others : Array(Cluster::NodeInfo), caller : Wire::Request::Caller) : Nil
      @cluster.try(&.admit_follower(path, "watch", caller))
      watch_changes(following, path, connection, gate, others, caller) { |event| connection.write_push(following, event) }
      connection.write_value(following.id, Hash(String, Value){"path" => path})
    end

    # Calls the block for each change on this node and `others`, one at a time.
    private def watch_changes(following : ClientConnection::Following, path : String, connection : ClientConnection, gate : Channel(Nil), others : Array(Cluster::NodeInfo), caller : Wire::Request::Caller, &block : Value -> Nil) : Nil
      mutex = Sync::Mutex.new
      sub_id = @broker.subscribe_watch(path, connection.id) do |event|
        gate.receive?
        # There may have been more in the queue.
        next if following.ended?
        event = begin
          (cluster = @cluster) ? cluster.visible_change(path, event, caller) : event
        rescue ex : Cluster::Slot::Ended
          SubscriptionBroker.closed_event("watch", path, ex.reason)
        end
        mutex.synchronize { block.call(event) } if event
      end
      connection.on_cancel(following) { @broker.unsubscribe(sub_id) }
      others.each { |node| watch_node(node, following, path, connection, gate, mutex, caller, block) }
    end

    private def watch_node(node : Cluster::NodeInfo, following : ClientConnection::Following, path : String, connection : ClientConnection, gate : Channel(Nil), mutex : Sync::Mutex, caller : Wire::Request::Caller, block : Value -> Nil) : Nil
      upstream, sub = @cluster.not_nil!.follow(node, Wire::Request.new("watch", path).by(caller), SubscriptionBroker::Subscription::DEFAULT_QUEUE_CAPACITY)
      connection.on_cancel(following) { upstream.close }
      spawn do
        gate.receive?
        while event = sub.events.receive?
          break if following.ended?
          mutex.synchronize { block.call(event) }
        end
        reason = sub.lagged? ? "lagged" : "node_lost"
        mutex.synchronize { block.call(SubscriptionBroker.closed_event("watch", path, reason)) }
      rescue IO::Error
        # The client is gone.
      ensure
        upstream.close
      end
    end

    private def follow_query(following : ClientConnection::Following, path : String, watch_prefix : String, connection : ClientConnection, gate : Channel(Nil), others : Array(Cluster::NodeInfo), caller : Wire::Request::Caller) : Nil
      last_value : Value = nil

      # The first event is only handled once `gate` opens. The client doesn't get to see any of them.
      watch_changes(following, watch_prefix, connection, gate, others, Wire::Request::Caller::INTERNAL) do |event|
        next if following.ended?
        if event.as(Hash(String, Value))["event"]? == "closed"
          reason = event.as(Hash(String, Value))["reason"].as(String)
          connection.write_push(following, SubscriptionBroker.closed_event("live_query", path, reason))
        else
          current = query(path, caller)
          unless current == last_value
            last_value = current
            connection.write_push(following, query_event("update", path, current))
          end
        end
      rescue ex : Error
        # The client has to know that its last result may be outdated.
        Log.warn { "Can't repeat the live query #{path.inspect}: #{ex.message}" }
        connection.write_push(following, SubscriptionBroker.closed_event("live_query", path, ex.is_a?(ClientError) && ex.code == "DENIED" ? "refused" : "failed"))
      end

      last_value = query(path, caller)
      connection.write_value(following.id, Hash(String, Value){"path" => path})
      connection.write_push(following, query_event("initial", path, last_value))
    end

    private def query(path : String, caller : Wire::Request::Caller) : Value
      cluster = @cluster || return @engine.get(path)
      # Replicas may not have the change yet that this is about.
      result = cluster.execute(Wire::Request.new("get", path, opts: Hash(String, Value){"consistency" => "primary"}).by(caller))
      raise result if result.is_a?(ClientError)
      result.as(Value)
    end

    private def query_event(event : String, path : String, value : Value) : Hash(String, Value)
      Hash(String, Value){"kind" => "live_query", "event" => event, "path" => path, "value" => value}
    end

    # Follows a path owned by another node over a dedicated connection to that node.
    private def relay_subscription(following : ClientConnection::Following, owner : Cluster::NodeInfo, request : Wire::Request, connection : ClientConnection, forwarded : Bool) : Nil
      # Which node to follow has been decided.
      request = Wire::Request.new(request.op, request.path, request.value, request.opts.try(&.reject("node"))).by(request.caller)
      upstream, sub = @cluster.not_nil!.follow(owner, request, 64, forwarded)
      connection.on_cancel(following) { upstream.close }
      connection.write_value(following.id, sub.ack)

      spawn do
        while event = sub.events.receive?
          connection.write_push(following, event)
        end
        # No-op if the owner already ended the subscription.
        kind = {"stream.follow" => "stream"}[request.op]? || request.op
        reason = sub.lagged? ? "lagged" : "node_lost"
        connection.write_push(following, SubscriptionBroker.closed_event(kind, request.path || ".", reason))
      rescue IO::Error
        # The client is gone.
      ensure
        upstream.close
      end
    end

    private def derive_watch_prefix(query_path : String) : String
      segs = @engine.parse_path(query_path)
      keys = Array(String).new
      segs.each do |seg|
        case seg
        when Pathological::KeySegment
          keys << seg.key
        else
          break
        end
      end
      keys.empty? ? "." : keys.join(".")
    end

    private def expire_loop : Nil
      until @closed
        sleep @expiry_interval
        now = FastClock.now
        expired = Array(String).new
        @engine.sweep_expired(now) { |path| expired << path }
        expired.each do |path|
          @engine.maintain_indexes_for(path, now)
          @broker.publish_mutation(path, "expired") if @broker.subscription_count > 0
        end
      end
    end
  end

  class ClientConnection
    # Reply buffers that grew past this are dropped instead of kept per connection.
    MAX_RETAINED_BUFFER = 1024 * 1024

    # As many as there are ids for.
    MAX_EXPECTED = 65_536

    # Connection-scoped prepared path handle format: `"PH"` + 4-byte big-endian UInt32.
    HANDLE_MAGIC_0     = 0x50_u8
    HANDLE_MAGIC_1     = 0x48_u8
    HANDLE_SIZE        =       6
    MAX_PREPARED_PLANS =     256

    def self.handle_bytes?(bytes : Bytes) : Bool
      bytes.size == HANDLE_SIZE && bytes.to_unsafe[0] == HANDLE_MAGIC_0 && bytes.to_unsafe[1] == HANDLE_MAGIC_1
    end

    getter id : UInt64
    getter address : String
    # The requests that wait for the cluster.
    getter session = Cluster::Session.new
    property auth_token : Security::AuthToken? = nil
    # Whether there were too many clients already when it came.
    property? surplus = false
    # Called when the client has said who it is.
    property on_auth : (-> Nil)?
    # Absolute deadline by which the client must authenticate, if required.
    property auth_deadline : Time::Instant?
    property set_read_timeout : (Time::Span -> Nil)?
    # What it may still do, if that is limited (lock-free read on every frame).
    @allowance = Atomic(Security::RateLimiter::Allowance?).new(nil)

    def set_allowance(allowance : Security::RateLimiter::Allowance?) : Nil
      old = @allowance.swap(allowance)
      old.try(&.release)
    end

    # Guards the socket, the coalesced reply buffer, and the subscription table.
    @write_mutex = Sync::Mutex.new
    @encode_buf = IO::Memory.new(512)
    @subscriptions = Hash(UInt16, Following).new

    # A subscription. Once it has ended, its id can be that of another one.
    class Following
      getter id : UInt16
      # What has to be done when it ends.
      getter cancels = Array(Proc(Nil)).new
      @ended = Atomic(Bool).new(false)

      def initialize(@id : UInt16)
      end

      def ended? : Bool
        @ended.get
      end

      def finish : Nil
        @ended.set(true)
        cancels.each(&.call)
      end
    end

    @prepared_plans = Hash(UInt32, Pathological::Plan).new
    @next_plan_id = 1_u32
    # Replies that will come later, and those that are ready to be sent.
    @expected = Atomic(Int32).new(0)
    @ready = Array({UInt16, Commands::Response, Bool}).new
    @ready_mutex = Sync::Mutex.new
    @sending = false
    SOCKET_BUFFER = IO::DEFAULT_BUFFER_SIZE

    def initialize(@id : UInt64, @socket : IO, @server : Server, @address : String = "")
    end

    def prepare_plan(plan : Pathological::Plan) : Bytes
      if @prepared_plans.size >= MAX_PREPARED_PLANS
        @prepared_plans.shift?
      end
      assigned = @next_plan_id
      @next_plan_id &+= 1_u32
      @next_plan_id = 1_u32 if @next_plan_id == 0_u32
      @prepared_plans[assigned] = plan
      bytes = Bytes.new(HANDLE_SIZE)
      bytes[0] = HANDLE_MAGIC_0
      bytes[1] = HANDLE_MAGIC_1
      IO::ByteFormat::BigEndian.encode(assigned, bytes[2, 4])
      bytes
    end

    def lookup_plan(handle : Bytes) : Pathological::Plan?
      return unless ClientConnection.handle_bytes?(handle)
      id = IO::ByteFormat::BigEndian.decode(UInt32, handle[2, 4])
      @prepared_plans[id]?
    end

    def run : Nil
      reader = Wire::BufferedFrameReader.new(@socket) { expects_replies? }
      reader.on_deadline = @set_read_timeout
      until @server.stopped?
        return rest if @server.closed? && !peer?
        deadline = @auth_deadline
        if deadline && Time.instant >= deadline
          break
        end
        begin
          frame = reader.read_frame(copy_payload: false, max_payload: max_payload, limit: limit, deadline: deadline)
        rescue ex : Wire::TooLargeError
          throttle(ex.header.payload_len)
          @server.refuse(ex, self)
          next
        end
        throttle(frame.payload.size)
        @server.handle(frame, self, flush: !reader.has_buffered?)
      end
    rescue ex : Wire::ProtocolError
      write_error(Wire::CONNECTION_ID, ClientError.new("PROTOCOL", ex.message || "Protocol error")) rescue nil
    rescue IO::Error
      # Client disconnected
    rescue ex
      Log.error { "Connection error: #{ex.message}" }
    ensure
      close_socket
      @server.unregister(self)
    end

    private def peer? : Bool
      @auth_token.try(&.peer?) || false
    end

    # Takes no more requests, but keeps the connection for the replies that are still missing.
    # The server closes it in the end.
    private def rest : Nil
      until @socket.closed?
        sleep 5.milliseconds
      end
    end

    # Waits if the client has done more than it may (lock-free when no limiter is active).
    private def throttle(bytes : Int) : Nil
      allowance = @allowance.get(:acquire) || return
      wait = allowance.take(bytes)
      return if wait <= Time::Span.zero
      @server.metrics.throttled.increment
      # Earlier replies may have been held back.
      flush
      sleep wait
    end

    # Whether the client has a token that it couldn't get any more.
    def outdated?(auth : Security::AuthManager) : Bool
      token = @auth_token
      token ? !auth.current?(token) : false
    end

    private def limit : Int32
      peer? ? Wire::MAX_FRAME_BYTES : Math.min(max_payload, @server.max_request_bytes)
    end

    private def max_payload : Int32
      @server.auth.enabled? && @auth_token.nil? ? Wire::MAX_UNAUTHENTICATED_FRAME_BYTES : Wire::MAX_FRAME_BYTES
    end

    # --- Subscriptions ---

    def reserve_subscription(id : UInt16) : Following
      @write_mutex.synchronize do
        if @subscriptions.has_key?(id)
          raise ClientError.new("BADREQUEST", "Id #{id} already has an active subscription")
        end
        @subscriptions[id] = Following.new(id)
      end
    end

    # Also runs the block when the subscription ends, or now if it has ended already.
    def on_cancel(following : Following, &block : -> _) : Nil
      active = @write_mutex.synchronize do
        following.cancels << -> { block.call; nil } if active?(following)
        active?(following)
      end
      block.call unless active
    end

    # Must be called with `@write_mutex` held.
    private def active?(following : Following) : Bool
      @subscriptions[following.id]?.same?(following)
    end

    def cancel_subscription(id : UInt16) : Bool
      following = @write_mutex.synchronize { @subscriptions.delete(id) }
      following.try(&.finish)
      !following.nil?
    end

    def cancel_all_subscriptions : Nil
      all = @write_mutex.synchronize do
        @subscriptions.values.tap { @subscriptions.clear }
      end
      all.each(&.finish)
    end

    # --- Late replies ---

    # Announces a call of `deliver`. Waits if there are too many already.
    def expect_reply : Nil
      while @expected.get >= MAX_EXPECTED
        sleep 1.millisecond
      end
      @expected.add(1)
    end

    def expects_replies? : Bool
      @expected.get > 0
    end

    # Sends a reply as soon as possible, but without waiting for that. Replies that aren't
    # `wanted` are only counted.
    def deliver(id : UInt16, response : Commands::Response, wanted : Bool) : Nil
      @ready_mutex.synchronize do
        @ready << {id, response, wanted}
        return if @sending
        @sending = true
      end
      spawn send_ready
    end

    private def send_ready : Nil
      done = false
      loop do
        replies = @ready_mutex.synchronize do
          if @ready.empty?
            @sending = false
            done = true
          end
          @ready.tap { @ready = Array({UInt16, Commands::Response, Bool}).new }
        end
        break if replies.empty?
        begin
          replies.each do |id, response, wanted|
            next unless wanted
            begin
              response.is_a?(ClientError) ? write_error(id, response, flush: false) : write_value(id, response, flush: false)
            rescue ex : ClientError
              @server.metrics.record_error(ex.code)
              write_error(id, ex, flush: false)
            end
          end
          flush
        rescue IO::Error
          # The client is gone.
        rescue ex
          Log.error { "Sending deferred reply failed: #{ex.message}" }
        ensure
          @expected.sub(replies.size)
        end
      end
    ensure
      unless done
        restart = @ready_mutex.synchronize do
          if @ready.empty?
            @sending = false
            false
          else
            true
          end
        end
        spawn send_ready if restart
      end
    end

    # --- Frames ---

    # Sends the value that the block encodes, unless it returns false.
    def write_encoded_get(id : UInt16, flush : Bool, & : IO::Memory -> Bool) : Bool
      @write_mutex.synchronize do
        start_pos = @encode_buf.pos
        encoded = false
        begin
          Wire::Frame.append(@encode_buf, Wire::FrameType::Response, id) { |io| encoded = yield io }
        rescue ex
          rewind_encode_buf(start_pos)
          raise ex
        end
        unless encoded
          rewind_encode_buf(start_pos)
          return false
        end
        flush_encoded(flush)
        true
      end
    end

    def write_value(id : UInt16, value : Value, flush : Bool = true) : Nil
      @write_mutex.synchronize do
        send_frame(Wire::FrameType::Response, id, flush) { |io| Wire::Codec.encode_value(value, io) }
      end
    end

    def write_stream_id(id : UInt16, stream_id : Data::StreamId, flush : Bool = true) : Nil
      @write_mutex.synchronize do
        send_frame(Wire::FrameType::Response, id, flush) { |io| Wire::Codec.encode_stream_id(stream_id.timestamp_ms, stream_id.seq, io) }
      end
    end

    def write_error(id : UInt16, error : ClientError, flush : Bool = true) : Nil
      @write_mutex.synchronize do
        send_frame(Wire::FrameType::Error, id, flush) { |io| Wire::Codec.encode_error(error, io) }
      end
    end

    # Sends an event unless the subscription has ended. A "closed" event ends it.
    def write_push(following : Following, event : Value) : Nil
      closing = event.as?(Hash(String, Value)).try(&.["event"]?) == "closed"
      flags = closing ? Wire::FrameFlags::EndOfStream : Wire::FrameFlags::None
      @write_mutex.synchronize do
        return unless active?(following)
        send_frame(Wire::FrameType::Push, following.id, true, flags) { |io| Wire::Codec.encode_value(event, io) }
        @subscriptions.delete(following.id) if closing
      end
      following.finish if closing
    end

    def flush : Nil
      @write_mutex.synchronize do
        flush_encoded(true)
      end
    end

    # Makes sure that what the client is about to hear of survives the end of the process.
    private def save : Nil
      return unless @session.unsaved?
      @session.unsaved = false
      @server.cluster.try(&.commit_journal)
    end

    # Must be called with `@write_mutex` held.
    private def send_frame(type : Wire::FrameType, id : UInt16, flush : Bool, flags : Wire::FrameFlags = Wire::FrameFlags::None, & : IO::Memory ->) : Nil
      start_pos = @encode_buf.pos
      begin
        Wire::Frame.append(@encode_buf, type, id, flags) { |io| yield io }
      rescue ex
        rewind_encode_buf(start_pos)
        raise ex
      end
      flush_encoded(flush)
    end

    private def rewind_encode_buf(pos : Int32) : Nil
      if pos == 0
        @encode_buf.clear
      else
        @encode_buf.pos = pos
      end
    end

    # Coalesces pipelined frames in `@encode_buf` until `flush` is true or buffer hits
    # `SOCKET_BUFFER`, turning 32-op pipelines into a single `@socket.write` syscall.
    private def flush_encoded(flush : Bool) : Nil
      size = @encode_buf.pos
      return unless flush || size >= SOCKET_BUFFER
      begin
        save
        if size > 0
          @socket.write(@encode_buf.to_slice[0, size])
          @encode_buf.clear
        end
        @socket.flush if flush
      rescue ex : IO::Error
        @encode_buf.clear
        # The frame may be half-written, so nothing valid can follow it.
        close_socket
        raise ex
      end
      @encode_buf = IO::Memory.new(512) if size > MAX_RETAINED_BUFFER
    end

    def close_socket : Nil
      @socket.close rescue nil
    end
  end
end
