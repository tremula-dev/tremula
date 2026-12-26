require "../client"
require "../shard_router"
require "../commands/schema"
require "./manifest"
require "./write_id"
require "./peer_pool"

module Tremula
  # A client that knows which node has which slot, so that requests don't have to be passed
  # on: writes go to the primary, and ordinary reads to any in-sync copy.
  #
  # Requests that fail because of the state of the cluster are repeated on another node.
  # Writes go on until they are done, and are never applied twice. If a reply takes long, the
  # client asks other nodes whether the one it is waiting for has been replaced.
  class ClusterClient
    # For this long after a write, reads of the same slot go to its primary, because a
    # replica may answer with data that is almost this old.
    READ_YOUR_WRITES_MS = 1500
    ATTEMPTS            =    8
    # When to look after a request that has no reply yet, and how often.
    PATIENCE_MS            =   30
    WATCH_MS               =   10
    MAX_REFRESH_BACKOFF_MS = 1000
    # How long to stay away from a node after a connection to it has failed.
    AVOID_MS = 1000
    # When to ask another node, too, if one doesn't say who has which slot.
    HEDGE = 25.milliseconds

    private record Placement, primary : String?, copies : Array(String)

    # A request that has been sent to a node.
    private class Outstanding
      getter node : String
      getter since : Int64 = Cluster.clock

      def initialize(@node : String)
      end
    end

    getter epoch = 0_i64
    getter router : ShardRouter

    @nodes = Hash(String, Cluster::NodeInfo).new
    @slots = Array(Placement).new
    @written = Hash(Int32, Int64).new
    @mutex = Mutex.new
    @peers : Cluster::PeerPool
    @run : String = Random::Secure.hex(8)
    @write_ids = Hash(Int32?, Cluster::WriteIds).new
    @closed = false
    @outstanding = Set(Outstanding).new
    @watching = false
    # When connections to nodes failed.
    @failed = Hash(String, Int64).new
    # Closed when the refresh that is going on is done.
    @refreshing : Channel(Nil)? = nil

    # `seeds` are the addresses of some nodes. The others are found through them. Writes that
    # aren't done after `write_timeout` raise an error, but may still take effect. Without it,
    # they take until the cluster has done them, or says that it can't.
    def initialize(@seeds : Array({String, Int32}), token : String? = nil, tls : Bool | OpenSSL::SSL::Context::Client = false, @write_timeout : Time::Span? = nil)
      raise ArgumentError.new("ClusterClient requires at least one seed address") if @seeds.empty?
      @router = ShardRouter.new(1)
      @peers = Cluster::PeerPool.new(token, tls)
      refresh!
    end

    def self.new(host : String, port : Int32)
      new([{host, port}])
    end

    # Finds out again which node has which slot.
    def refresh! : Nil
      candidates = @mutex.synchronize do
        now = Cluster.clock
        good, bad = @nodes.values.shuffle!.partition { |node| !avoid?(node.id, now) }
        good + bad
      end
      @seeds.each { |host, port| candidates << Cluster::NodeInfo.new("seed #{host}:#{port}", host, host, port) }

      # A node that hangs mustn't keep the others from answering.
      replies = Channel(Value | Exception).new(candidates.size)
      waiting = 0
      error : Exception? = nil
      until candidates.empty? && waiting == 0
        if node = candidates.shift?
          waiting += 1
          ask_for_topology(node, replies)
        end
        select
        when reply = replies.receive
          waiting -= 1
          return apply_topology(reply) if reply.is_a?(Hash(String, Value))
          error = reply.as?(Exception)
        when timeout(candidates.empty? ? 5.seconds : HEDGE)
          break if candidates.empty?
        end
      end
      raise error || Error.new("Unable to reach any cluster node")
    end

    private def ask_for_topology(node : Cluster::NodeInfo, replies : Channel(Value | Exception)) : Nil
      spawn { replies.send(topology_of(node)) }
    end

    private def topology_of(node : Cluster::NodeInfo) : Value | Exception
      @peers.get(node).call(Wire::Request.new("cluster.topology"), timeout: 5.seconds)
    rescue ex
      ex
    end

    # Like `refresh!`, but all fibers that need it at the same time share one.
    private def refresh_together : Nil
      current, mine = @mutex.synchronize do
        if current = @refreshing
          {current, false}
        else
          {@refreshing = Channel(Nil).new, true}
        end
      end
      unless mine
        current.receive?
        return
      end
      begin
        refresh!
      rescue IO::Error | Error
        # There will be another attempt.
      ensure
        @mutex.synchronize { @refreshing = nil }
        current.close
      end
    end

    # Sends something to a node. If that turns out to have been replaced, this raises an
    # `IO::Error` instead of waiting for it.
    private def send_to(node : Cluster::NodeInfo, & : Client -> T) : T forall T
      entry = Outstanding.new(node.id)
      @mutex.synchronize do
        @outstanding << entry
        unless @watching
          @watching = true
          spawn watch_outstanding
        end
      end
      begin
        yield @peers.get(node)
      rescue ex : IO::Error
        @mutex.synchronize { @failed[node.id] = Cluster.clock }
        raise ex
      ensure
        @mutex.synchronize { @outstanding.delete(entry) }
      end
    end

    # Runs while there are requests, and a little longer.
    private def watch_outstanding : Nil
      idle = 0
      backoff = WATCH_MS.to_i64
      last_refresh = 0_i64
      loop do
        sleep WATCH_MS.milliseconds
        late = @mutex.synchronize do
          idle = @outstanding.empty? ? idle + 1 : 0
          if @closed || idle > 50
            @watching = false
            return
          end
          now = Cluster.clock
          # The oldest come first.
          @outstanding.first?.try { |entry| now - entry.since > PATIENCE_MS }
        end
        if late
          now = Cluster.clock
          if now - last_refresh >= backoff
            last_refresh = now
            # This closes the connections to nodes that were replaced.
            refresh_together
            backoff = Math.min(backoff * 2, MAX_REFRESH_BACKOFF_MS.to_i64)
          end
        else
          backoff = WATCH_MS.to_i64
        end
      end
    end

    # Must be called with the mutex held.
    private def avoid?(id : String, now : Int64) : Bool
      @failed[id]?.try { |time| now - time < AVOID_MS } || false
    end

    # The node that is the primary for `path`, or nil if the path is spread over all slots.
    def owner_for(path : String) : Cluster::NodeInfo?
      slot = @router.route(path).slot || return nil
      @mutex.synchronize { @slots[slot]?.try(&.primary).try { |id| @nodes[id]? } }
    end

    def nodes : Array(Cluster::NodeInfo)
      @mutex.synchronize { @nodes.values }
    end

    def call(op : String, path : String? = nil, value : Value = nil, opts : Hash(String, Value)? = nil) : Value
      call(Wire::Request.new(op, path, value, opts))
    end

    def call(request : Wire::Request) : Value
      return write(request) if Commands::Schema.writes?(request)
      attempts = 0
      loop do
        attempts += 1
        begin
          return send_to(target(request, false), &.call(request))
        rescue ex : ClientError
          raise ex unless ex.code == "TRYAGAIN" && attempts < ATTEMPTS
        rescue ex : IO::Error
          raise ex if attempts >= ATTEMPTS
        end
        try_elsewhere(attempts)
      end
    end

    private def write(request : Wire::Request) : Value
      with_ids([request]) do |identified|
        repeat_until_done do
          result = send_to(target(request, true), &.call(identified.first))
          note_write(request)
          return result
        end
      end
    end

    # Sends the requests to the right nodes at the same time, and returns the results in
    # order. Requests for the same slot are carried out in order.
    def pipeline(requests : Array(Wire::Request)) : Array(Value)
      results = Array(Value).new(requests.size, nil)
      remaining = (0...requests.size).to_a
      with_ids(requests) do |identified|
        repeat_until_done do
          remaining, error = run_groups(identified, remaining, results)
          raise error if error
        end
      end
      results
    end

    # Runs the requests with the given indices. Returns those that have to be repeated, with
    # the reason.
    private def run_groups(requests : Array(Wire::Request), indices : Array(Int32), results : Array(Value)) : {Array(Int32), Exception?}
      groups = by_target(requests, indices)
      done = Channel({Array(Int32), Array(Value) | Exception}).new(groups.size)
      groups.each { |node, group| spawn { done.send({group, run_group(node, group.map { |i| requests[i] })}) } }
      failed = Array(Int32).new
      temporary : Exception? = nil
      final : Exception? = nil
      groups.size.times do
        group, result = done.receive
        if result.is_a?(Array(Value))
          group.each_with_index { |index, i| results[index] = result[i] }
        elsif temporary?(result)
          temporary = result
          failed.concat(group)
        else
          final = result
        end
      end
      indices.each { |i| note_write(requests[i]) if Commands::Schema.writes?(requests[i]) }
      raise final if final
      {failed.sort!, temporary}
    end

    # Everything for the same slot has to go the same way to stay in order.
    private def by_target(requests : Array(Wire::Request), indices : Array(Int32)) : Hash(Cluster::NodeInfo, Array(Int32))
      written = indices.select { |i| Commands::Schema.writes?(requests[i]) }.map { |i| slot_of(requests[i]) }.to_set
      targets = Hash(Int32?, Cluster::NodeInfo).new
      indices.group_by do |i|
        slot = slot_of(requests[i])
        written.includes?(slot) ? (targets[slot] ||= target(requests[i], true)) : target(requests[i], false)
      end
    end

    private def run_group(node : Cluster::NodeInfo, requests : Array(Wire::Request)) : Array(Value) | Exception
      send_to(node, &.pipeline(requests))
    rescue ex
      ex
    end

    # Whether the same request can work later, or on another node.
    private def temporary?(ex : Exception) : Bool
      ex.is_a?(IO::Error) || (ex.is_a?(ClientError) && ex.code == "TRYAGAIN")
    end

    private def repeat_until_done(& : ->) : Nil
      deadline = @write_timeout.try { |span| Cluster.clock + span.total_milliseconds.to_i64 }
      attempts = 0
      loop do
        attempts += 1
        begin
          yield
          return
        rescue ex : ClientError | IO::Error
          raise ex if !temporary?(ex) || @closed || (deadline && Cluster.clock > deadline)
        end
        try_elsewhere(attempts)
      end
    end

    private def try_elsewhere(attempts : Int32) : Nil
      # The first repetition goes to another node, which waits for the next primary if necessary.
      sleep Random.rand(1..Math.min(250, 5 << Math.min(attempts, 6))).milliseconds if attempts > 1
      refresh_together
    end

    # Yields the requests with an id for each write, by which nodes recognise those they have
    # already carried out.
    private def with_ids(requests : Array(Wire::Request), & : Array(Wire::Request) ->) : Nil
      taken = Array({Cluster::WriteIds, Cluster::WriteId}).new
      identified = requests.map do |request|
        next request if !Commands::Schema.writes?(request) || request.opts.try(&.["write_id"]?)
        ids = write_ids(slot_of(request))
        id = ids.take
        taken << {ids, id}
        id.attach(request)
      end
      yield identified
    ensure
      taken.try(&.each { |ids, id| ids.answered(id) })
    end

    # Each slot has its own numbers, so that one that has to wait for a new primary doesn't
    # keep the others from forgetting old results.
    private def write_ids(slot : Int32?) : Cluster::WriteIds
      @mutex.synchronize { @write_ids[slot] ||= Cluster::WriteIds.new("#{@run}.#{slot || "all"}") }
    end

    def get(path : String, consistency : String? = nil) : Value
      call("get", path, opts: options(consistency))
    end

    def get_meta(path : String, consistency : String? = nil) : Hash(String, Value)?
      call("get_meta", path, opts: options(consistency)).as?(Hash(String, Value))
    end

    def set(path : String, value : Value, ttl_ms : Int64? = nil, ttl_s : Int64? = nil, if_version : Int64? = nil, consistency : String? = nil) : Bool
      opts = options(consistency) || Hash(String, Value).new
      opts["ttl_ms"] = ttl_ms if ttl_ms
      opts["ttl_ms"] = ttl_s * 1000 if ttl_s
      opts["if_version"] = if_version if if_version
      call("set", path, value, opts.empty? ? nil : opts).as(Bool)
    end

    def incr(path : String, delta : Int64 = 1_i64, consistency : String? = nil) : Int64
      call("incr", path, delta == 1 ? nil : delta, options(consistency)).as(Int64)
    end

    def del(path : String, consistency : String? = nil) : Int64
      call("del", path, opts: options(consistency)).as(Int64)
    end

    def index_create(name : String, prefix : String, field : String) : Hash(String, Value)
      call("index.create", prefix, opts: Hash(String, Value){"name" => name, "field" => field}).as(Hash(String, Value))
    end

    def index_query(name : String, value : Value, include_values : Bool = false) : Value
      opts = Hash(String, Value){"name" => name}
      opts["include_values"] = true if include_values
      call("index.query", value: value, opts: opts)
    end

    def close : Nil
      @closed = true
      @peers.close_all
    end

    private def options(consistency : String?) : Hash(String, Value)?
      Hash(String, Value){"consistency" => consistency} if consistency
    end

    private def slot_of(request : Wire::Request) : Int32?
      Commands::Schema.each_path(request) { |path| return @router.route(path).slot }
      nil
    end

    private def note_write(request : Wire::Request) : Nil
      slot = slot_of(request) || return
      @mutex.synchronize { @written[slot] = Cluster.clock }
    end

    private def target(request : Wire::Request, writes : Bool) : Cluster::NodeInfo
      slot = slot_of(request)
      primary_only = writes || request.opts.try(&.["consistency"]?) == "primary"
      @mutex.synchronize do
        if slot && (placement = @slots[slot]?)
          primary_only ||= Cluster.clock - (@written[slot]? || Int64::MIN // 2) < READ_YOUR_WRITES_MS
          id = primary_only ? placement.primary : (placement.copies.sample unless placement.copies.empty?)
          node = @nodes[id]? if id
          # Any other node passes the request on.
          return node if node && !avoid?(node.id, Cluster.clock)
        end
        now = Cluster.clock
        good = @nodes.values.reject { |other| avoid?(other.id, now) }
        good.empty? ? @nodes.values.sample : good.sample
      end
    end

    private def apply_topology(topology : Hash(String, Value)) : Nil
      rules = Hash(String, Int32).new
      topology["rules"].as(Hash(String, Value)).each { |prefix, depth| rules[prefix] = depth.as(Int64).to_i32 }
      router = ShardRouter.new(topology["slot_count"].as(Int64).to_i32, topology["default_depth"].as(Int64).to_i32, rules)
      nodes = Hash(String, Cluster::NodeInfo).new
      topology["nodes"].as(Hash(String, Value)).each do |id, value|
        node = Cluster::NodeInfo.from_value(id, value)
        nodes[id] = node unless node.suspended
      end
      slots = topology["slots"].as(Array(Value)).map do |raw|
        slot = raw.as(Hash(String, Value))
        primary = slot["primary"].as(String?)
        copies = slot["in_sync"].as(Array(Value)).map(&.as(String))
        copies << primary if primary
        copies.select! { |id| nodes.has_key?(id) }
        Placement.new(primary, copies)
      end

      @mutex.synchronize do
        epoch = topology["epoch"].as(Int64)
        return if epoch < @epoch || nodes.empty?
        @failed.select! { |id, _| nodes.has_key?(id) }
        @epoch = epoch
        @router = router
        @nodes = nodes
        @slots = slots
      end
      @peers.keep_only(nodes.keys)
    end
  end
end
