require "socket"
require "openssl"
require "./tls_socket"
require "./types"
require "./errors"
require "./wire/frame"
require "./wire/codec"

module TaskHive
  # A push subscription opened by `Client#stream_follow`, `#watch`, or `#live_query`.
  #
  # `events` is closed when the subscription ends. If that happened because this side
  # read too slowly, `lagged?` is true and events were missed.
  class ClientSubscription
    getter id : UInt16
    getter path : String
    getter ack : Value
    getter events : Channel(Value)
    getter? lagged : Bool = false

    def initialize(@id : UInt16, @path : String, @events : Channel(Value))
    end

    def receive : Value
      @events.receive
    end

    # Returns nil on timeout, and once the subscription has ended.
    def receive?(timeout : Time::Span) : Value?
      select
      when ev = @events.receive?
        ev
      when timeout(timeout)
        nil
      end
    end

    def closed? : Bool
      @events.closed?
    end

    # :nodoc:
    def acknowledge(@ack : Value) : Nil
    end

    # Queues an event without blocking, because the connection's only reader calls
    # this. Returns false if the buffer was full, which ends the subscription.
    #
    # :nodoc:
    def deliver(event : Value) : Bool
      select
      when @events.send(event)
        true
      else
        @lagged = true
        @events.close
        false
      end
    rescue Channel::ClosedError
      true
    end
  end

  # Native multiplexed binary CBOR client for TaskHive.
  # A background reader fiber demultiplexes Response, Error, and Push frames by id,
  # so a single connection can follow streams / watch subtrees while concurrently
  # executing normal requests and pipelines.
  class Client
    # Raised if a request was not sent because the connection is closed, so that it can't
    # have had any effect.
    class NotSentError < IO::Error
    end

    # Longest run of ids a single pipeline batch takes, so that long pipelines leave
    # ids for everything else sharing the connection.
    MAX_PIPELINE_BATCH = 16_384

    # Lightweight waiter for a contiguous range of pipelined ids [base_id, base_id + count).
    # Replaces N per-request Channels and Hash entries with 1 allocation and 1 wakeup.
    private class PipelineBatch
      getter base_id : UInt16
      getter count : Int32
      getter frames : Array(Wire::Frame?)
      getter done : Channel(Nil)
      @remaining : Int32

      def initialize(@base_id : UInt16, @count : Int32)
        @frames = Array(Wire::Frame?).new(@count, nil)
        @remaining = @count
        @done = Channel(Nil).new(1)
      end

      def covers?(id : UInt16) : Bool
        0 <= id.to_i32 - @base_id < @count
      end

      # Stores the frame for an id it `covers?`. Returns true once all have arrived.
      def deliver(frame : Wire::Frame) : Bool
        @frames[frame.id.to_i32 - @base_id] = frame
        @remaining -= 1
        @done.send(nil) if @remaining == 0
        @remaining == 0
      end
    end

    @socket : IO
    @write_mutex = Mutex.new
    @encode_buf = IO::Memory.new(512)
    # Guards everything below.
    @state_mutex = Mutex.new
    @next_id = 1
    @pending = Hash(UInt16, Channel(Wire::Frame)).new
    @batches = Array(PipelineBatch).new
    @subscriptions = Hash(UInt16, ClientSubscription).new
    @closed = false
    @close_reason : String? = nil

    # `tls_name` is what the certificate of the server has to be for, if that isn't `host`.
    def self.new(
      host : String = "127.0.0.1",
      port : Int32 = Server::DEFAULT_PORT,
      tls : Bool | OpenSSL::SSL::Context::Client = false,
      connect_timeout : Time::Span? = nil,
      tls_name : String? = nil,
    )
      socket = TCPSocket.new(host, port, connect_timeout: connect_timeout)
      socket.sync = false
      socket.tcp_nodelay = true
      return new(socket) unless tls
      # The handshake must not take forever either.
      socket.read_timeout = connect_timeout
      context = tls.is_a?(OpenSSL::SSL::Context::Client) ? tls : OpenSSL::SSL::Context::Client.new
      encrypted = TLSSocket.client(socket, context, tls_name || host)
      socket.read_timeout = nil
      new(encrypted)
    end

    def self.unix(path : String)
      new(UNIXSocket.new(path))
    end

    def initialize(@socket : IO)
      spawn reader_loop
    end

    def close : Nil
      shut_down("Client is closed")
    end

    def closed? : Bool
      @closed
    end

    def call(
      op : String,
      path : String? = nil,
      value : Value = nil,
      opts : Hash(String, Value)? = nil,
      forwarded : Bool = false,
    ) : Value
      call(Wire::Request.new(op: op, path: path, value: value, opts: opts), forwarded: forwarded)
    end

    # `forwarded` is for cluster nodes: it stops the receiver from routing the request on.
    # Without a reply within `timeout`, the connection is taken to be broken and closed.
    def call(request : Wire::Request, forwarded : Bool = false, timeout : Time::Span? = nil) : Value
      flags = forwarded ? Wire::FrameFlags::Forwarded : Wire::FrameFlags::None
      reply = Channel(Wire::Frame).new(1)
      id = register(1) { |new_id| @pending[new_id] = reply }
      begin
        write_requests(id, flags, &.call(request))
      rescue ex
        @state_mutex.synchronize { @pending.delete(id) }
        raise ex
      end
      unwrap_frame(timeout ? await(reply, timeout) : await(reply))
    end

    # Sends a request without asking for a reply. Failures are not reported.
    def send_no_reply(op : String, path : String? = nil, value : Value = nil, opts : Hash(String, Value)? = nil) : Nil
      raise closed_error if @closed
      request = Wire::Request.new(op: op, path: path, value: value, opts: opts)
      write_requests(Wire::CONNECTION_ID, Wire::FrameFlags::NoReply, &.call(request))
    end

    # Send requests pipelined on the same connection and collect responses in order.
    def pipeline(requests : Array(Wire::Request)) : Array(Value)
      results = Array(Value).new(requests.size)
      offset = 0
      while offset < requests.size
        count = Math.min(MAX_PIPELINE_BATCH, requests.size - offset)
        pipeline_batch(requests, offset, count) { |frame| results << unwrap_frame(frame) }
        offset += count
      end
      results
    end

    private def pipeline_batch(requests : Array(Wire::Request), offset : Int32, count : Int32, & : Wire::Frame ->) : Nil
      batch : PipelineBatch? = nil
      id = register(count) { |base_id| @batches << (batch = PipelineBatch.new(base_id, count)) }
      batch = batch.not_nil!
      begin
        write_requests(id, Wire::FrameFlags::None) do |write|
          count.times { |i| write.call(requests.unsafe_fetch(offset + i)) }
        end
      rescue ex
        # Replies to the requests already sent would be taken for replies to later
        # ones that get the same ids.
        shut_down("Pipeline was interrupted: #{ex.message}")
        raise ex
      end
      await(batch.done)
      batch.frames.each { |frame| yield frame.not_nil! }
    end

    # --- Live Push Subscriptions ---

    def stream_follow(path : String, after : String = "$", buffer_size : Int32 = 64) : ClientSubscription
      subscribe(Wire::Request.new("stream.follow", path, opts: Hash(String, Value){"after" => after}), buffer_size)
    end

    def watch(path : String = ".", buffer_size : Int32 = 64) : ClientSubscription
      subscribe(Wire::Request.new("watch", path), buffer_size)
    end

    def live_query(query_path : String, watch_prefix : String? = nil, buffer_size : Int32 = 64) : ClientSubscription
      opts = watch_prefix ? Hash(String, Value){"watch_prefix" => watch_prefix} : nil
      subscribe(Wire::Request.new("live_query", query_path, opts: opts), buffer_size)
    end

    # :nodoc:
    def subscribe(request : Wire::Request, buffer_size : Int32 = 64, forwarded : Bool = false) : ClientSubscription
      flags = forwarded ? Wire::FrameFlags::Forwarded : Wire::FrameFlags::None
      reply = Channel(Wire::Frame).new(1)
      events = Channel(Value).new(buffer_size)
      sub : ClientSubscription? = nil
      id = register(1) do |new_id|
        @pending[new_id] = reply
        @subscriptions[new_id] = sub = ClientSubscription.new(new_id, request.path || ".", events)
      end
      sub = sub.not_nil!

      begin
        write_requests(id, flags, &.call(request))
        sub.acknowledge(unwrap_frame(await(reply)))
      rescue ex
        @state_mutex.synchronize do
          @pending.delete(id)
          @subscriptions.delete(id)
        end
        raise ex
      end
      sub
    end

    # Returns false if the subscription had already ended.
    def unsubscribe(sub : ClientSubscription) : Bool
      # Once it has ended, its id may belong to another subscription.
      return false unless @state_mutex.synchronize { @subscriptions[sub.id]? == sub }

      was_active = call("unsubscribe", value: sub.id.to_i64).as(Bool)
      # The server sends nothing for this id after that reply, so it can be reused.
      @state_mutex.synchronize { @subscriptions.delete(sub.id) if @subscriptions[sub.id]? == sub }
      sub.events.close
      was_active
    end

    # --- Auth, Metrics, Leases & Batches ---

    def auth(token : String) : Hash(String, Value)
      call("auth", value: token).as(Hash(String, Value))
    end

    def metrics : Hash(String, Value)
      call("metrics").as(Hash(String, Value))
    end

    def memory_top(limit : Int64 = 10_i64) : Array(Value)
      call("memory.top", opts: Hash(String, Value){"limit" => limit}).as(Array(Value))
    end

    def batch(ops : Array(Wire::Request), guards : Array(Hash(String, Value)) = Array(Hash(String, Value)).new, path : String? = nil, consistency : String? = nil) : Hash(String, Value)
      opts = build_opts(consistency: consistency)
      (opts ||= Hash(String, Value).new)["guards"] = guards.map(&.as(Value)) unless guards.empty?
      call("batch", path: path, value: ops.map(&.to_value.as(Value)), opts: opts).as(Hash(String, Value))
    end

    def lease_acquire(path : String, ttl_ms : Int64, owner : String) : Hash(String, Value)
      call("lease.acquire", path: path, value: owner, opts: Hash(String, Value){"ttl_ms" => ttl_ms}).as(Hash(String, Value))
    end

    def lease_renew(path : String, fence : Int64, ttl_ms : Int64) : Hash(String, Value)
      call("lease.renew", path: path, value: fence, opts: Hash(String, Value){"ttl_ms" => ttl_ms}).as(Hash(String, Value))
    end

    def lease_release(path : String, fence : Int64) : Bool
      call("lease.release", path: path, value: fence).as(Bool)
    end

    # Has a node give all its slots to others: the named one, or the one this is connected
    # to. `cluster_topology` shows how far it has got.
    def cluster_drain(node : String? = nil) : Hash(String, Value)
      call("cluster.drain", value: node).as(Hash(String, Value))
    end

    # Lets the cluster use the newest format that all its nodes know, after an upgrade of all of them.
    def cluster_upgrade : Hash(String, Value)
      call("cluster.upgrade").as(Hash(String, Value))
    end

    # --- Core Convenience API ---

    def ping(msg : String? = nil) : Value
      call("ping", value: msg)
    end

    def hello : Hash(String, Value)
      call("hello").as(Hash(String, Value))
    end

    def info : Hash(String, Value)
      call("info").as(Hash(String, Value))
    end

    # In a cluster, `consistency` can be "eventual", which allows any replica that is up to
    # date to within a second to reply, or "primary".
    def get(path : String, consistency : String? = nil) : Value
      call("get", path: path, opts: build_opts(consistency: consistency))
    end

    def get_meta(path : String, consistency : String? = nil) : Hash(String, Value)?
      call("get_meta", path: path, opts: build_opts(consistency: consistency)).as?(Hash(String, Value))
    end

    # In a cluster, `consistency` decides what a write waits for: "eventual" for nothing but
    # the primary, "replicated" for all in-sync replicas, "durable" also for the object store.
    def set(
      path : String,
      value : Value,
      ttl_ms : Int64? = nil,
      ttl_s : Int64? = nil,
      idle_ttl_ms : Int64? = nil,
      expires_at : Time? = nil,
      nx : Bool = false,
      xx : Bool = false,
      keep_ttl : Bool = false,
      if_version : Int64? = nil,
      consistency : String? = nil,
    ) : Bool
      opts = build_opts(ttl_ms: ttl_ms, ttl_s: ttl_s, idle_ttl_ms: idle_ttl_ms, expires_at: expires_at, nx: nx, xx: xx, keep_ttl: keep_ttl, if_version: if_version, consistency: consistency)
      call("set", path: path, value: value, opts: opts).as(Bool)
    end

    def merge(path : String, value : Value, ttl_ms : Int64? = nil, ttl_s : Int64? = nil, expires_at : Time? = nil, consistency : String? = nil) : Bool
      opts = build_opts(ttl_ms: ttl_ms, ttl_s: ttl_s, expires_at: expires_at, consistency: consistency)
      call("merge", path: path, value: value, opts: opts).as(Bool)
    end

    def del(path : String, consistency : String? = nil) : Int64
      call("del", path: path, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def exists?(path : String) : Bool
      call("exists", path: path).as(Bool)
    end

    def type(path : String) : String
      call("type", path: path).as(String)
    end

    def children(path : String = ".") : Array(String)
      call("children", path: path).as(Array(Value)).map(&.as(String))
    end

    def incr(path : String, delta : Int64 = 1_i64, consistency : String? = nil) : Int64
      call("incr", path: path, value: delta == 1_i64 ? nil : delta, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def decr(path : String, delta : Int64 = 1_i64) : Int64
      call("decr", path: path, value: delta == 1_i64 ? nil : delta).as(Int64)
    end

    def incr_float(path : String, delta : Float64) : Float64
      call("incr_float", path: path, value: delta).as(Float64)
    end

    def toggle(path : String) : Bool
      call("toggle", path: path).as(Bool)
    end

    def expire(path : String, ttl_ms : Int64? = nil, ttl_s : Int64? = nil, expires_at : Time? = nil) : Bool
      opts = build_opts(ttl_ms: ttl_ms, ttl_s: ttl_s, expires_at: expires_at)
      call("expire", path: path, opts: opts).as(Bool)
    end

    def persist(path : String) : Bool
      call("persist", path: path).as(Bool)
    end

    def pttl(path : String) : Int64
      call("pttl", path: path).as(Int64)
    end

    def ttl(path : String) : Int64
      ms = pttl(path)
      ms < 0 ? ms : (ms + 500) // 1000
    end

    # --- Lists & Sets ---

    def list_push(path : String, values : Array(Value), left : Bool = false) : Int64
      opts = left ? {"left" => true.as(Value)} : nil
      call("list.push", path: path, value: values, opts: opts).as(Int64)
    end

    def list_pop(path : String, left : Bool = false) : Value
      opts = left ? {"left" => true.as(Value)} : nil
      call("list.pop", path: path, opts: opts)
    end

    def list_range(path : String, start : Int64 = 0_i64, stop : Int64 = -1_i64) : Array(Value)
      call("list.range", path: path, opts: {"start" => start.as(Value), "stop" => stop.as(Value)}).as(Array(Value))
    end

    def list_len(path : String) : Int64
      call("list.len", path: path).as(Int64)
    end

    def set_add(path : String, members : Array(Value)) : Int64
      call("set.add", path: path, value: members).as(Int64)
    end

    def set_rem(path : String, members : Array(Value)) : Int64
      call("set.rem", path: path, value: members).as(Int64)
    end

    def set_members(path : String) : Set(Value)
      call("set.members", path: path).as(Set(Value))
    end

    def set_is_member?(path : String, member : Value) : Bool
      call("set.is_member", path: path, value: member).as(Bool)
    end

    def set_card(path : String) : Int64
      call("set.card", path: path).as(Int64)
    end

    # --- Streams ---

    def stream_add(path : String, payload : Value, max_len : Int64? = nil, max_age_ms : Int64? = nil, id : String? = nil) : String
      opts = Hash(String, Value).new
      opts["max_len"] = max_len if max_len
      opts["max_age_ms"] = max_age_ms if max_age_ms
      opts["id"] = id if id
      call("stream.add", path: path, value: payload, opts: opts.empty? ? nil : opts).as(String)
    end

    def stream_range(path : String, start : String = "-", stop : String = "+", count : Int64? = nil) : Array(Value)
      opts = Hash(String, Value){"start" => start, "end" => stop}
      opts["count"] = count if count
      call("stream.range", path: path, opts: opts).as(Array(Value))
    end

    def stream_len(path : String) : Int64
      call("stream.len", path: path).as(Int64)
    end

    def stream_group_create(path : String, group : String, start : String = "$") : Bool
      call("stream.group.create", path: path, opts: Hash(String, Value){"group" => group, "start" => start}).as(Bool)
    end

    def stream_group_read(path : String, group : String, consumer : String, count : Int64 = 10_i64) : Array(Value)
      call("stream.group.read", path: path, opts: Hash(String, Value){"group" => group, "consumer" => consumer, "count" => count}).as(Array(Value))
    end

    def stream_group_ack(path : String, group : String, ids : Array(String)) : Int64
      arr = Array(Value).new(ids.size)
      ids.each { |id| arr << id }
      call("stream.group.ack", path: path, value: arr, opts: Hash(String, Value){"group" => group}).as(Int64)
    end

    # --- Sorted Sets ---

    def zset_add(path : String, member : Value, score : Float64) : Int64
      call("zset.add", path: path, value: [([member, score] of Value).as(Value)] of Value).as(Int64)
    end

    def zset_range(path : String, start : Int64 = 0_i64, stop : Int64 = -1_i64, reverse : Bool = false) : Array(Value)
      call("zset.range", path: path, opts: Hash(String, Value){"start" => start, "stop" => stop, "reverse" => reverse}).as(Array(Value))
    end

    def zset_score(path : String, member : Value) : Float64?
      call("zset.score", path: path, value: member).as?(Float64)
    end

    def zset_rank(path : String, member : Value, reverse : Bool = false) : Int64?
      call("zset.rank", path: path, value: member, opts: Hash(String, Value){"reverse" => reverse}).as?(Int64)
    end

    # --- Bloom, HLL, Time Series, Bitmaps ---

    def bloom_add(path : String, item : Value) : Int64
      call("bloom.add", path: path, value: [item] of Value).as(Int64)
    end

    def bloom_exists?(path : String, item : Value) : Bool
      call("bloom.exists", path: path, value: item).as(Bool)
    end

    def hll_add(path : String, items : Array(Value)) : Bool
      call("hll.add", path: path, value: items).as(Bool)
    end

    def hll_count(path : String) : Int64
      call("hll.count", path: path).as(Int64)
    end

    def ts_add(path : String, value : Float64, timestamp_ms : Int64? = nil) : Array(Value)
      opts = timestamp_ms ? Hash(String, Value){"timestamp_ms" => timestamp_ms} : nil
      call("ts.add", path: path, value: value, opts: opts).as(Array(Value))
    end

    def ts_aggregate(path : String, agg : String, bucket_ms : Int64) : Array(Value)
      call("ts.aggregate", path: path, opts: Hash(String, Value){"agg" => agg, "bucket_ms" => bucket_ms}).as(Array(Value))
    end

    def bit_set(path : String, offset : Int64, value : Int64) : Int64
      call("bit.set", path: path, value: value, opts: Hash(String, Value){"offset" => offset}).as(Int64)
    end

    def bit_get(path : String, offset : Int64) : Int64
      call("bit.get", path: path, opts: Hash(String, Value){"offset" => offset}).as(Int64)
    end

    def bit_count(path : String) : Int64
      call("bit.count", path: path).as(Int64)
    end

    # --- Sharding & Admin ---

    def shard_set_depth(prefix : String, depth : Int32) : Bool
      call("shard.set_depth", path: prefix, value: depth.to_i64).as(Bool)
    end

    def shard_route(path : String) : Hash(String, Value)
      call("shard.route", path: path).as(Hash(String, Value))
    end

    def shard_rules : Hash(String, Value)
      call("shard.rules").as(Hash(String, Value))
    end

    # --- Opt-in Secondary Indexes ---

    def index_create(name : String, prefix : String, field : String) : Hash(String, Value)
      call("index.create", path: prefix, opts: Hash(String, Value){
        "name"  => name,
        "field" => field,
      }).as(Hash(String, Value))
    end

    def index_drop(name : String) : Bool
      call("index.drop", opts: Hash(String, Value){"name" => name}).as(Bool)
    end

    def index_list : Array(Value)
      call("index.list").as(Array(Value))
    end

    def index_query(name : String, value : Value, include_values : Bool = false) : Value
      opts = Hash(String, Value){"name" => name}
      opts["include_values"] = true if include_values
      call("index.query", value: value, opts: opts)
    end

    # --- Cluster Admin ---

    def cluster_topology : Hash(String, Value)
      call("cluster.topology").as(Hash(String, Value))
    end

    def flush : Bool
      call("flush").as(Bool)
    end

    # Has complete copies of the slots written to the object store, except where nothing has changed.
    # With `all`, also there, and what is damaged is replaced.
    def save(all : Bool = false) : Int64
      call("save", opts: all ? Hash(String, Value){"all" => true} : nil).as(Int64)
    end

    # Finds `count` consecutive ids that nothing is using and yields the first one to
    # record its waiter, all in one step.
    private def register(count : Int32, & : UInt16 ->) : UInt16
      @state_mutex.synchronize do
        raise NotSentError.new(@close_reason || "Connection closed") if @closed
        base = @next_id
        wrapped = false
        loop do
          if base + count - 1 > UInt16::MAX
            raise Error.new("No free request ids on this connection") if wrapped
            wrapped = true
            base = 1
          end
          break unless busy = highest_id_in_use(base, count)
          base = busy + 1
        end
        @next_id = base + count
        yield base.to_u16
        base.to_u16
      end
    end

    # The highest id in use within [base, base + count), if any.
    private def highest_id_in_use(base : Int32, count : Int32) : Int32?
      last = base + count - 1
      highest = nil
      if count == 1
        id = base.to_u16
        highest = base if @pending.has_key?(id) || @subscriptions.has_key?(id)
      else
        {@pending, @subscriptions}.each do |table|
          table.each_key { |used| highest = Math.max(highest || 0, used.to_i32) if base <= used <= last }
        end
      end
      @batches.each do |batch|
        batch_last = batch.base_id.to_i32 + batch.count - 1
        highest = Math.max(highest || 0, batch_last) if batch.base_id <= last && batch_last >= base
      end
      highest
    end

    # Yields a writer that sends each request it is given as one frame, with ids
    # counting up from `id` (or fixed at 0), then flushes.
    private def write_requests(id : UInt16, flags : Wire::FrameFlags, & : Proc(Wire::Request, Nil) ->) : Nil
      @write_mutex.synchronize do
        next_id = id
        yield ->(request : Wire::Request) do
          slice = Wire::Frame.build(@encode_buf, Wire::FrameType::Request, next_id, flags) do |io|
            Wire::Codec.encode_request(request, io)
          end
          @socket.write(slice)
          next_id &+= 1 unless next_id == Wire::CONNECTION_ID
          nil
        end
        @socket.flush
      rescue ex : IO::Error
        # A frame may be half-written, so nothing valid can follow it.
        shut_down(ex.message || "Write failed")
        raise ex
      end
    end

    private def await(channel : Channel(T)) : T forall T
      channel.receive
    rescue Channel::ClosedError
      raise closed_error
    end

    private def await(channel : Channel(T), timeout : Time::Span) : T forall T
      select
      when result = channel.receive
        result
      when timeout(timeout)
        shut_down("No reply within #{timeout.total_seconds} seconds")
        raise closed_error
      end
    rescue Channel::ClosedError
      raise closed_error
    end

    private def closed_error : IO::Error
      IO::Error.new(@close_reason || "Connection closed")
    end

    private def shut_down(reason : String) : Nil
      @state_mutex.synchronize do
        return if @closed
        @closed = true
        @close_reason = reason
        @pending.each_value(&.close)
        @pending.clear
        @batches.each(&.done.close)
        @batches.clear
        @subscriptions.each_value(&.events.close)
        @subscriptions.clear
      end
      @socket.close rescue nil
    end

    private def reader_loop : Nil
      reader = Wire::BufferedFrameReader.new(@socket)
      until @closed
        frame = reader.read_frame(copy_payload: true)
        case frame.type
        in .response?, .error?
          if frame.id == Wire::CONNECTION_ID
            shut_down("Server closed the connection: #{Wire::Codec.decode_error(frame.payload).message}")
            return
          end
          deliver_reply(frame)
        in .push?
          deliver_push(frame)
        in .request?
          raise Wire::ProtocolError.new("Unexpected Request frame from server")
        end
      end
    rescue ex
      shut_down(ex.message || "Connection closed")
    end

    private def deliver_reply(frame : Wire::Frame) : Nil
      @state_mutex.synchronize do
        if reply = @pending.delete(frame.id)
          reply.send(frame)
        elsif index = @batches.index(&.covers?(frame.id))
          @batches.delete_at(index) if @batches[index].deliver(frame)
        end
      end
    end

    private def deliver_push(frame : Wire::Frame) : Nil
      sub = @state_mutex.synchronize do
        frame.flags.end_of_stream? ? @subscriptions.delete(frame.id) : @subscriptions[frame.id]?
      end
      return unless sub

      delivered = sub.deliver(Wire::Codec.decode_value(frame.payload))
      if frame.flags.end_of_stream?
        sub.events.close
      elsif !delivered
        # Runs separately because the reply arrives on this fiber.
        spawn { unsubscribe(sub) rescue nil }
      end
    end

    private def unwrap_frame(frame : Wire::Frame) : Value
      raise Wire::Codec.decode_error(frame.payload) if frame.type.error?
      Wire::Codec.decode_value(frame.payload)
    end

    private def build_opts(
      ttl_ms : Int64? = nil,
      ttl_s : Int64? = nil,
      idle_ttl_ms : Int64? = nil,
      expires_at : Time? = nil,
      nx : Bool = false,
      xx : Bool = false,
      keep_ttl : Bool = false,
      if_version : Int64? = nil,
      consistency : String? = nil,
    ) : Hash(String, Value)?
      opts = Hash(String, Value).new
      opts["consistency"] = consistency if consistency
      opts["ttl_ms"] = ttl_ms if ttl_ms
      opts["ttl_ms"] = ttl_s * 1000 if ttl_s
      opts["idle_ttl_ms"] = idle_ttl_ms if idle_ttl_ms
      opts["expires_at"] = expires_at if expires_at
      opts["nx"] = true if nx
      opts["xx"] = true if xx
      opts["keep_ttl"] = true if keep_ttl
      opts["if_version"] = if_version if if_version
      opts.empty? ? nil : opts
    end
  end
end
