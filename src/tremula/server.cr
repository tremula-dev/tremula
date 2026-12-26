require "socket"
require "openssl"
require "./tls_socket"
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
require "./wire/frame"
require "./wire/codec"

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
    @connections_mutex = Mutex.new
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
        next nil unless storage && control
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
    end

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

      sample_metrics = @metrics.tick_and_should_sample?
      start_t = sample_metrics ? Time.instant : nil
      op_name = "unknown"

      begin
        raw = Wire::Codec.decode_raw_request(frame.payload)
        op_name = Commands::Schema::OPS.has_key?(raw.op) ? raw.op : "unknown"
        return if try_fast_path(raw, frame, connection, flush)

        request = raw.to_request
        reject_surplus(request, connection) if connection.surplus?
        Commands::Schema.validate!(request)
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

    # Zero-allocation path for dotted GET, and for INCR by one when nothing has to
    # observe the write. Returns false if the request needs the general path.
    private def try_fast_path(raw : Wire::RawRequest, frame : Wire::Frame, connection : ClientConnection, flush : Bool) : Bool
      return false if @auth.enabled? || connection.surplus? || frame.flags.no_reply? || !raw.value.nil? || raw.opts
      return false if frame.flags.forwarded? && !connection.auth_token.try(&.peer?)
      op = raw.op
      return false unless op == "get" || op == "incr"
      path = raw.path_bytes || return false
      dp = DottedPath.try_parse(path) || return false

      if cluster = @cluster
        # Writes that arrived earlier may still be waiting.
        return false if op != "get" || connection.session.waiting?
        slot, depth = cluster.local_route(dp) || return false
        return connection.write_encoded_get(frame.id, flush) do |io|
          cluster.with_readable(slot) { slot.shard.get_dotted_encoded(dp, depth, io, FastClock.now) }
        end
      end

      slot_id, depth = @engine.router.route_dotted(dp) || return false
      shard = @engine.shards[slot_id]
      if op == "get"
        return connection.write_encoded_get(frame.id, flush) do |io|
          shard.get_dotted_encoded(dp, depth, io, FastClock.now)
          true
        end
      end

      return false unless @engine.indexes.empty? && @broker.subscription_count == 0 && @engine.budget.limit == 0
      connection.write_value(frame.id, shard.incr_by_dotted(dp, depth, 1_i64, FastClock.now), flush: flush)
      true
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
      return unless @auth.enabled? || @cluster
      # Skipping cluster routing is reserved for peers.
      @auth.authorize!(connection.auth_token, "cluster.forward", nil) if frame.flags.forwarded?
      Commands::Schema.each_access(request) do |op, path|
        @auth.authorize!(connection.auth_token, op, path)
      end
    end

    private def execute(request : Wire::Request, frame : Wire::Frame, connection : ClientConnection) : Commands::Response | Cluster::Deferred
      case request.op
      when "auth"
        token = authenticate!(request.value.as(String), connection)
        Hash(String, Value){"authenticated" => true, "name" => token.name}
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
      if request.op.starts_with?("cluster.") || request.op.starts_with?("replica.")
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
      id = frame.id
      path = request.path || "."
      connection.reserve_subscription(id)
      gate = Channel(Nil).new

      begin
        # Changes are announced by the node that makes them.
        source = request.op == "live_query" ? watch_prefix(path, request) : path
        forwarded = frame.flags.forwarded?
        remote = @cluster.try { |cluster| forwarded ? cluster.followed_node(request) : cluster.remote_primary(source) }
        if remote
          relay_subscription(id, remote, request, connection, forwarded)
        else
          others = forwarded ? nil : @cluster.try(&.other_primaries(source))
          others ||= Array(Cluster::NodeInfo).new
          case request.op
          when "stream.follow" then follow_stream(id, path, request, connection, gate)
          when "live_query"    then follow_query(id, path, source, connection, gate, others)
          else                      watch_subtree(id, path, connection, gate, others)
          end
        end
      rescue ex
        connection.cancel_subscription(id)
        raise ex
      ensure
        gate.close
      end
    end

    private def follow_stream(id : UInt16, path : String, request : Wire::Request, connection : ClientConnection, gate : Channel(Nil)) : Nil
      after = request.opts.try(&.["after"]?).as?(String) || "$"
      replayed_to : Data::StreamId? = nil

      sub_id = @broker.subscribe_stream(path, connection.id) do |event|
        gate.receive?
        # An entry added while history was being read is in both.
        if (last = replayed_to) && (entry_id = event.as(Hash(String, Value))["id"]?.as?(String))
          next if Data::StreamId.parse(entry_id) <= last
        end
        connection.write_push(id, event)
      end
      connection.on_cancel(id) { @broker.unsubscribe(sub_id) }

      history = after == "$" ? [] of Data::StreamEntry : @engine.stream_after(path, Data::StreamId.parse(after))
      replayed_to = history.last?.try(&.id)

      connection.write_value(id, Hash(String, Value){"path" => path})
      history.each do |entry|
        connection.write_push(id, Hash(String, Value){
          "kind"    => "stream",
          "event"   => "entry",
          "path"    => path,
          "id"      => entry.id.to_s,
          "payload" => entry.payload,
        })
      end
    end

    private def watch_subtree(id : UInt16, path : String, connection : ClientConnection, gate : Channel(Nil), others : Array(Cluster::NodeInfo)) : Nil
      watch_changes(id, path, connection, gate, others) { |event| connection.write_push(id, event) }
      connection.write_value(id, Hash(String, Value){"path" => path})
    end

    # Calls the block for each change on this node and `others`, one at a time.
    private def watch_changes(id : UInt16, path : String, connection : ClientConnection, gate : Channel(Nil), others : Array(Cluster::NodeInfo), &block : Value -> Nil) : Nil
      mutex = Mutex.new
      sub_id = @broker.subscribe_watch(path, connection.id) do |event|
        gate.receive?
        mutex.synchronize { block.call(event) }
      end
      connection.on_cancel(id) { @broker.unsubscribe(sub_id) }
      others.each { |node| watch_node(node, id, path, connection, gate, mutex, block) }
    end

    private def watch_node(node : Cluster::NodeInfo, id : UInt16, path : String, connection : ClientConnection, gate : Channel(Nil), mutex : Mutex, block : Value -> Nil) : Nil
      upstream, sub = @cluster.not_nil!.follow(node, Wire::Request.new("watch", path), SubscriptionBroker::Subscription::DEFAULT_QUEUE_CAPACITY)
      connection.on_cancel(id) { upstream.close }
      spawn do
        gate.receive?
        while event = sub.events.receive?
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

    private def watch_prefix(path : String, request : Wire::Request) : String
      request.opts.try(&.["watch_prefix"]?).as?(String) || derive_watch_prefix(path)
    end

    private def follow_query(id : UInt16, path : String, watch_prefix : String, connection : ClientConnection, gate : Channel(Nil), others : Array(Cluster::NodeInfo)) : Nil
      last_value : Value = nil

      # The first event is only handled once `gate` opens.
      watch_changes(id, watch_prefix, connection, gate, others) do |event|
        if event.as(Hash(String, Value))["event"]? == "closed"
          reason = event.as(Hash(String, Value))["reason"].as(String)
          connection.write_push(id, SubscriptionBroker.closed_event("live_query", path, reason))
        else
          current = query(path)
          unless current == last_value
            last_value = current
            connection.write_push(id, query_event("update", path, current))
          end
        end
      rescue ex : Error
        # The client has to know that its last result may be outdated.
        Log.warn { "Can't repeat the live query #{path.inspect}: #{ex.message}" }
        connection.write_push(id, SubscriptionBroker.closed_event("live_query", path, "failed"))
      end

      last_value = query(path)
      connection.write_value(id, Hash(String, Value){"path" => path, "watch_prefix" => watch_prefix})
      connection.write_push(id, query_event("initial", path, last_value))
    end

    private def query(path : String) : Value
      cluster = @cluster || return @engine.get(path)
      # Replicas may not have the change yet that this is about.
      result = cluster.execute(Wire::Request.new("get", path, opts: Hash(String, Value){"consistency" => "primary"}))
      raise result if result.is_a?(ClientError)
      result.as(Value)
    end

    private def query_event(event : String, path : String, value : Value) : Hash(String, Value)
      Hash(String, Value){"kind" => "live_query", "event" => event, "path" => path, "value" => value}
    end

    # Follows a path owned by another node over a dedicated connection to that node.
    private def relay_subscription(id : UInt16, owner : Cluster::NodeInfo, request : Wire::Request, connection : ClientConnection, forwarded : Bool) : Nil
      # Which node to follow has been decided.
      request = Wire::Request.new(request.op, request.path, request.value, request.opts.try(&.reject("node")))
      upstream, sub = @cluster.not_nil!.follow(owner, request, 64, forwarded)
      connection.on_cancel(id) { upstream.close }
      connection.write_value(id, sub.ack)

      spawn do
        while event = sub.events.receive?
          connection.write_push(id, event)
        end
        # No-op if the owner already ended the subscription.
        kind = {"stream.follow" => "stream"}[request.op]? || request.op
        reason = sub.lagged? ? "lagged" : "node_lost"
        connection.write_push(id, SubscriptionBroker.closed_event(kind, request.path || ".", reason))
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
    # What it may still do, if that is limited.
    @allowance : Security::RateLimiter::Allowance?
    @allowance_mutex = Mutex.new

    def set_allowance(allowance : Security::RateLimiter::Allowance?) : Nil
      old = @allowance_mutex.synchronize do
        prev = @allowance
        @allowance = allowance
        prev
      end
      old.try(&.release)
    end

    # Guards the socket, the encode buffer, and the subscription table. Sharing it
    # is what guarantees that no Push follows the reply to an `unsubscribe`.
    @write_mutex = Mutex.new
    @encode_buf = IO::Memory.new(256)
    @subscriptions = Hash(UInt16, Proc(Nil)).new
    # Replies that will come later, and those that are ready to be sent.
    @expected = Atomic(Int32).new(0)
    @ready = Array({UInt16, Commands::Response, Bool}).new
    @ready_mutex = Mutex.new
    @sending = false
    # How much the socket has been given since it was last flushed.
    @held_back = 0
    SOCKET_BUFFER = IO::DEFAULT_BUFFER_SIZE

    def initialize(@id : UInt64, @socket : IO, @server : Server, @address : String = "")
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

    # Waits if the client has done more than it may.
    private def throttle(bytes : Int) : Nil
      allowance = @allowance_mutex.synchronize { @allowance }
      wait = allowance.try(&.take(bytes)) || return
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

    def reserve_subscription(id : UInt16) : Nil
      @write_mutex.synchronize do
        if @subscriptions.has_key?(id)
          raise ClientError.new("BADREQUEST", "Id #{id} already has an active subscription")
        end
        @subscriptions[id] = -> { }
      end
    end

    # Also runs the block when the subscription ends, or now if it has ended already.
    def on_cancel(id : UInt16, &block : -> _) : Nil
      active = @write_mutex.synchronize do
        previous = @subscriptions[id]?
        @subscriptions[id] = -> { previous.call; block.call; nil } if previous
        !previous.nil?
      end
      block.call unless active
    end

    def cancel_subscription(id : UInt16) : Bool
      cancel = @write_mutex.synchronize { @subscriptions.delete(id) }
      cancel.try &.call
      !cancel.nil?
    end

    def cancel_all_subscriptions : Nil
      cancels = @write_mutex.synchronize do
        procs = @subscriptions.values
        @subscriptions.clear
        procs
      end
      cancels.each(&.call)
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
        encoded = false
        slice = Wire::Frame.build(@encode_buf, Wire::FrameType::Response, id) { |io| encoded = yield io }
        send_slice(slice, flush) if encoded
        encoded
      end
    end

    def write_value(id : UInt16, value : Value, flush : Bool = true) : Nil
      @write_mutex.synchronize do
        send_frame(Wire::FrameType::Response, id, flush) { |io| Wire::Codec.encode_value(value, io) }
      end
    end

    def write_error(id : UInt16, error : ClientError, flush : Bool = true) : Nil
      @write_mutex.synchronize do
        send_frame(Wire::FrameType::Error, id, flush) { |io| Wire::Codec.encode_error(error, io) }
      end
    end

    # Sends an event unless the subscription has ended. A "closed" event ends it.
    def write_push(id : UInt16, event : Value) : Nil
      closing = event.as?(Hash(String, Value)).try(&.["event"]?) == "closed"
      flags = closing ? Wire::FrameFlags::EndOfStream : Wire::FrameFlags::None
      cancel = @write_mutex.synchronize do
        return unless @subscriptions.has_key?(id)
        send_frame(Wire::FrameType::Push, id, true, flags) { |io| Wire::Codec.encode_value(event, io) }
        @subscriptions.delete(id) if closing
      end
      cancel.try &.call
    end

    def flush : Nil
      @write_mutex.synchronize do
        save
        @socket.flush
      end
    end

    # Makes sure that what the client is about to hear of survives the end of the process.
    private def save : Nil
      @held_back = 0
      return unless @session.unsaved?
      @session.unsaved = false
      @server.cluster.try(&.commit_journal)
    end

    # Must be called with `@write_mutex` held.
    private def send_frame(type : Wire::FrameType, id : UInt16, flush : Bool, flags : Wire::FrameFlags = Wire::FrameFlags::None, & : IO::Memory ->) : Nil
      send_slice(Wire::Frame.build(@encode_buf, type, id, flags) { |io| yield io }, flush)
    end

    private def send_slice(slice : Bytes, flush : Bool) : Nil
      begin
        # The buffer of the socket makes room for itself if there is too much.
        @held_back += slice.bytesize
        save if flush || @held_back >= SOCKET_BUFFER
        @socket.write(slice)
        @socket.flush if flush
      rescue ex : IO::Error
        # The frame may be half-written, so nothing valid can follow it.
        close_socket
        raise ex
      end
      @encode_buf = IO::Memory.new(256) if slice.bytesize > MAX_RETAINED_BUFFER
    end

    def close_socket : Nil
      @socket.close rescue nil
    end
  end
end
