require "./spec_helper"

private def opts(**kv) : Hash(String, Tremula::Value)
  h = Hash(String, Tremula::Value).new
  kv.each { |k, v| h[k.to_s] = v.as(Tremula::Value) }
  h
end

private def hex(str : String) : Bytes
  str.delete(' ').hexbytes
end

private def with_server(auth = Tremula::Security::AuthManager.new, &)
  engine = Tremula::Engine.new(shard_count: 2, depth_rules: {"sessions" => 2})
  server = Tremula::Server.new("127.0.0.1", 0, engine: engine, auth: auth, workers: 2)
  spawn server.start
  begin
    yield server, server.port.not_nil!
  ensure
    server.close
  end
end

# A bare socket, so these examples exercise the bytes and not our own client.
private class RawConn
  def initialize(port : Int32)
    @socket = TCPSocket.new("127.0.0.1", port)
    @socket.read_timeout = 2.seconds
  end

  def write(bytes : Bytes) : Nil
    @socket.write(bytes)
    @socket.flush
  end

  def request(id : Int32, body : String, flags : Int32 = 0) : Nil
    payload = hex(body)
    write(hex("11%02x%04x%08x" % {flags, id, payload.size}))
    write(payload)
  end

  def request(id : Int32, req : Tremula::Wire::Request, flags : Int32 = 0) : Nil
    request(id, Tremula::Wire::Codec.encode_request(req).hexstring, flags)
  end

  def read : Tremula::Wire::Frame
    Tremula::Wire::Frame.read(@socket)
  end

  def eof? : Bool
    @socket.read_byte.nil?
  rescue IO::Error
    true
  end

  def close : Nil
    @socket.close
  end
end

private def value_of(frame : Tremula::Wire::Frame) : Tremula::Value
  Tremula::Wire::Codec.decode_value(frame.payload)
end

private def error_code(frame : Tremula::Wire::Frame) : String
  frame.type.should eq Tremula::Wire::FrameType::Error
  Tremula::Wire::Codec.decode_error(frame.payload).code
end

# The last event is sent right before the subscription is taken away.
private def expect_no_subscriptions(server : Tremula::Server) : Nil
  deadline = Time.instant + 3.seconds
  until server.broker.subscription_count == 0 || Time.instant > deadline
    sleep 1.millisecond
  end
  server.broker.subscription_count.should eq 0
end

describe "Wire protocol" do
  describe "header" do
    it "is 8 bytes: version|type, flags, id, payload length" do
      io = IO::Memory.new
      Tremula::Wire::Frame.new(Tremula::Wire::FrameType::Request, 0x0102_u16, Bytes[0xf6], Tremula::Wire::FrameFlags::NoReply).write(io)
      io.to_slice.hexstring.should eq "110101020000" + "0001" + "f6"
    end

    it "rejects other versions, unknown types, undefined flags and oversize frames" do
      [
        "21000001 00000000", # version 2
        "47455420 2f204854", # "GET / HT"
        "1f000001 00000000", # type 15
        "11020001 00000000", # COMPRESSED is reserved
        "11800001 00000000", # undefined flag
        "12080001 00000000", # END_OF_STREAM on a Response
        "11000001 ffffffff", # 4 GiB
      ].each do |bytes|
        expect_raises(Tremula::Wire::ProtocolError) { Tremula::Wire::Frame.read(IO::Memory.new(hex(bytes))) }
      end
    end
  end

  describe "request encoding" do
    it "is a positional array with trailing nulls omitted" do
      {
        Tremula::Wire::Request.new("ping")                                      => "81 64 70696e67",
        Tremula::Wire::Request.new("get", "a.b")                                => "82 63 676574 63 612e62",
        Tremula::Wire::Request.new("ping", value: 1_i64)                        => "83 64 70696e67 f6 01",
        Tremula::Wire::Request.new("set", "a", 1_i64, opts(ttl_ms: 60_000_i64)) => "84 63 736574 61 61 01 a1 66 74746c5f6d73 19 ea60",
      }.each do |request, bytes|
        Tremula::Wire::Codec.encode_request(request).should eq hex(bytes)
        Tremula::Wire::Codec.encode_value(request.to_value).should eq hex(bytes)
        decoded = Tremula::Wire::Codec.decode_request(hex(bytes))
        {decoded.op, decoded.path, decoded.value, decoded.opts}.should eq({request.op, request.path, request.value, request.opts})
      end
    end

    it "rejects anything else" do
      [
        "a1 62 6f70 64 70696e67",     # v1 map envelope
        "80",                         # no op
        "85 64 70696e67 f6 f6 f6 f6", # five elements
        "81 01",                      # op is not text
        "82 63 676574 01",            # path is not text
        "84 63 676574 61 61 f6 01",   # opts is not a map
        "81 64 70696e67 00",          # trailing bytes
      ].each do |bytes|
        expect_raises(Tremula::Wire::DecodeError) { Tremula::Wire::Codec.decode_request(hex(bytes)) }
      end
    end
  end

  describe "CBOR profile" do
    it "decodes what mainstream encoders emit" do
      decode = ->(s : String) { Tremula::Wire::Codec.decode_value(hex(s)) }
      decode.call("f9 3c00").should eq 1.0
      decode.call("f9 c400").should eq -4.0
      decode.call("f9 0001").should eq 5.960464477539063e-8
      decode.call("f9 7c00").should eq Float64::INFINITY
      decode.call("f9 7e00").as(Float64).nan?.should be_true
      decode.call("fa 47c35000").should eq 100_000.0
      decode.call("f7").should be_nil
      decode.call("c1 1a 514b67b0").should eq Time.utc(2013, 3, 21, 20, 4, 0)
      decode.call("c1 fb 41d452d9ec200000").should eq Time.utc(2013, 3, 21, 20, 4, 0, nanosecond: 500_000_000)
      decode.call("3b 7fffffffffffffff").should eq Int64::MIN
    end

    it "rejects hostile or lossy input without allocating for it" do
      {
        "huge array"       => "9a 7ffffff0",
        "huge map"         => "ba 7ffffff0",
        "huge text"        => "7a 7ffffff0",
        "length > Int32"   => "9b ffffffffffffffff",
        "indefinite array" => "9f 01 ff",
        "int > Int64::MAX" => "1b ffffffffffffffff",
        "int < Int64::MIN" => "3b ffffffffffffffff",
        "bignum tag"       => "c2 41 01",
        "invalid UTF-8"    => "61 ff",
        "non-text key"     => "a1 01 02",
        "duplicate key"    => "a2 6161 01 6161 02",
        "bad datetime"     => "c0 61 78",
        "truncated"        => "82 01",
        "trailing bytes"   => "01 01",
        "deep nesting"     => "81" * 5000 + "01",
      }.each do |name, bytes|
        Tremula::Wire::Codec.decode_value(hex(bytes))
        fail "accepted #{name}"
      rescue Tremula::Wire::DecodeError
      end
    end
  end

  describe "on a socket" do
    it "answers the documented exchange byte for byte" do
      with_server do |_, port|
        conn = RawConn.new(port)
        conn.write(hex("11 00 0001 00000006 81 64 70696e67"))
        frame = conn.read
        {frame.type, frame.id, frame.payload.hexstring}.should eq({Tremula::Wire::FrameType::Response, 1_u16, "64706f6e67"})
        conn.close
      end
    end

    it "keeps the connection open after a bad payload and closes it after a bad frame" do
      with_server do |_, port|
        conn = RawConn.new(port)
        conn.request(7, "a0")
        bad = conn.read
        {bad.id, error_code(bad)}.should eq({7_u16, "BADREQUEST"})
        conn.request(8, "81 64 70696e67")
        value_of(conn.read).should eq "pong"

        conn.write(hex("21 00 0009 00000000"))
        fatal = conn.read
        {fatal.id, error_code(fatal)}.should eq({0_u16, "PROTOCOL"})
        conn.eof?.should be_true
      end
    end

    it "reserves id 0 for requests that expect no reply" do
      with_server do |_, port|
        conn = RawConn.new(port)
        conn.request(0, Tremula::Wire::Request.new("set", "a", 1_i64), flags: 0x01)
        conn.request(0, Tremula::Wire::Request.new("incr", "a"), flags: 0x01)
        conn.request(0, Tremula::Wire::Request.new("get", "a.b.c"), flags: 0x01) # WRONGTYPE, also unanswered
        conn.request(5, Tremula::Wire::Request.new("get", "a"))
        reply = conn.read
        {reply.id, value_of(reply)}.should eq({5_u16, 2_i64})

        conn.request(0, "81 64 70696e67")
        error_code(conn.read).should eq "PROTOCOL"
        conn.eof?.should be_true
      end
    end

    it "caps frames from connections that have not authenticated" do
      auth = Tremula::Security::AuthManager.new
      auth.add_rule_spec("s3cret:app:*=rwsa")
      with_server(auth) do |_, port|
        conn = RawConn.new(port)
        conn.write(hex("11 00 0001 00100000"))
        error_code(conn.read).should eq "PROTOCOL"

        client = Tremula::Client.new("127.0.0.1", port)
        client.auth("s3cret")
        client.set("big", "x" * 200_000).should be_true
        client.close
      end
    end
  end

  describe "operation schemas" do
    it "rejects unknown ops, unknown options, and misplaced or mistyped arguments" do
      with_server do |_, port|
        client = Tremula::Client.new("127.0.0.1", port)
        code = ->(op : String, path : String?, value : Tremula::Value, o : Hash(String, Tremula::Value)?) do
          begin
            client.call(op, path, value, o)
            "OK"
          rescue ex : Tremula::ClientError
            ex.code
          end
        end
        code.call("nope", nil, nil, nil).should eq "UNKNOWNOP"
        code.call("set", "a", 1_i64, opts(ttl: 5_i64)).should eq "BADREQUEST"
        code.call("set", "a", 1_i64, opts(ttl_ms: "5")).should eq "BADREQUEST"
        code.call("set", "a", nil, nil).should eq "BADREQUEST"
        code.call("set", nil, 1_i64, nil).should eq "BADREQUEST"
        code.call("get", "a", 1_i64, nil).should eq "BADREQUEST"
        code.call("list.push", "a", 1_i64, nil).should eq "BADREQUEST"
        code.call("incr", "a", nil, opts(delta: 1_i64)).should eq "BADREQUEST"
        code.call("lease.acquire", "a", "me", nil).should eq "BADREQUEST"
        code.call("set", "a", 1_i64, opts(ttl_ms: nil, nx: true)).should eq "OK"
        client.close
      end
    end

    it "documents every op, and only those ops, in guides/PROTOCOL.md" do
      doc = File.read(File.join(__DIR__, "..", "guides", "PROTOCOL.md"))
      documented = doc.scan(/^\| `([a-z_.]+)` \| (?:yes|optional|-) \|/m).map(&.[1])
      documented.sort.should eq Tremula::Commands::Schema::OPS.keys.sort!
    end

    it "documents each op's path, value, and options as the schema defines them" do
      doc = File.read(File.join(__DIR__, "..", "guides", "PROTOCOL.md"))
      Tremula::Commands::Schema::OPS.each do |name, op|
        doc.should contain "| `#{name}` | #{Tremula::Commands::Schema.doc_columns(op)} |"
      end
    end

    it "assigns slots as guides/PROTOCOL.md says" do
      router = Tremula::ShardRouter.new(256, 1, {"sessions" => 2})
      doc = File.read(File.join(__DIR__, "..", "guides", "PROTOCOL.md"))
      vectors = doc.scan(/^\| `([a-z0-9.]+)` \| `([a-z0-9.]+)` \| (\d+) \|$/m)
      vectors.size.should eq 4
      vectors.each do |match|
        route = router.route(match[1])
        {route.owner_key, route.slot}.should eq({match[2], match[3].to_i})
      end
    end

    it "matches the hex vectors in guides/PROTOCOL.md" do
      doc = File.read(File.join(__DIR__, "..", "guides", "PROTOCOL.md"))
      vectors = doc.scan(/^\| (.+?) \| `(1[0-9a-f] [0-9a-f ]+)` \|$/m)
      vectors.size.should be >= 8
      vectors.each do |match|
        frame = Tremula::Wire::Frame.read(IO::Memory.new(hex(match[2])))
        buffer = IO::Memory.new
        reencoded = if frame.type.request?
                      Tremula::Wire::Codec.encode_request(Tremula::Wire::Codec.decode_request(frame.payload))
                    else
                      Tremula::Wire::Codec.encode_value(value_of(frame))
                    end
        Tremula::Wire::Frame.new(frame.type, frame.id, reencoded, frame.flags).write(buffer)
        buffer.to_slice.hexstring.should eq match[2].delete(' ')
      end
    end

    it "authorizes every path a request touches" do
      auth = Tremula::Security::AuthManager.new
      auth.add_rule_spec("t:app:pub=rws")
      with_server(auth) do |server, port|
        server.engine.set("secret", 1_i64)
        client = Tremula::Client.new("127.0.0.1", port)
        client.auth("t")
        client.set("pub.a", 1_i64).should be_true
        nested = [Tremula::Wire::Request.new("get", "secret").to_value.as(Tremula::Value)] of Tremula::Value
        guard = [opts(path: "secret", op: "exists").as(Tremula::Value)] of Tremula::Value
        ok_ops = [Tremula::Wire::Request.new("get", "pub.a").to_value.as(Tremula::Value)] of Tremula::Value
        [
          {"batch", nested, nil},
          {"batch", ok_ops, opts(guards: guard)},
          {"hll.merge", nil, opts(sources: ["secret".as(Tremula::Value)] of Tremula::Value)},
          {"bit.op", nil, opts(op: "or", sources: ["secret".as(Tremula::Value)] of Tremula::Value)},
        ].each do |op, value, o|
          expect_raises(Tremula::ClientError, /NOPERM/) { client.call(op, "pub", value.as(Tremula::Value), o) }
        end
        flush = [["flush".as(Tremula::Value)] of Tremula::Value] of Tremula::Value
        expect_raises(Tremula::ClientError, /BADREQUEST/) { client.call("batch", "pub", flush.as(Tremula::Value)) }
        client.close
      end
    end

    it "only lets cluster admins set FORWARDED when ACLs are on" do
      auth = Tremula::Security::AuthManager.new
      auth.add_rule_spec("t:app:pub=rws")
      with_server(auth) do |_, port|
        client = Tremula::Client.new("127.0.0.1", port)
        client.auth("t")
        expect_raises(Tremula::ClientError, /NOPERM/) { client.call("get", "pub.a", forwarded: true) }
        client.close
      end
    end
  end

  describe "subscriptions" do
    it "uses the request id, acks before pushing, and pushes nothing after unsubscribe is answered" do
      with_server do |server, port|
        conn = RawConn.new(port)
        conn.request(9, Tremula::Wire::Request.new("watch", "sessions.s1"))
        ack = conn.read
        {ack.type, ack.id}.should eq({Tremula::Wire::FrameType::Response, 9_u16})

        conn.request(9, Tremula::Wire::Request.new("watch", "sessions.s2"))
        error_code(conn.read).should eq "BADREQUEST"

        conn.request(10, Tremula::Wire::Request.new("set", "sessions.s1.v", 1_i64))
        frames = [conn.read, conn.read]
        push = frames.find!(&.type.push?)
        {push.id, push.flags.none?}.should eq({9_u16, true})
        value_of(push).as(Hash(String, Tremula::Value))["event"].should eq "change"

        conn.request(11, Tremula::Wire::Request.new("unsubscribe", value: 9_i64))
        value_of(conn.read).should be_true
        conn.request(12, Tremula::Wire::Request.new("set", "sessions.s1.v", 2_i64))
        conn.read.id.should eq 12_u16
        conn.request(13, "81 64 70696e67")
        conn.read.id.should eq 13_u16
        expect_no_subscriptions(server)
        conn.close
      end
    end

    it "cannot cancel another connection's subscription" do
      with_server do |server, port|
        a = RawConn.new(port)
        b = RawConn.new(port)
        a.request(1, Tremula::Wire::Request.new("watch", "x"))
        a.read
        b.request(1, Tremula::Wire::Request.new("unsubscribe", value: 1_i64))
        value_of(b.read).should be_false
        server.broker.subscription_count.should eq 1
        a.close
        b.close
      end
    end

    it "replays history in order before live entries, without duplicates" do
      with_server do |_, port|
        ctx = Tremula::Client.new("127.0.0.1", port)
        200.times { |i| ctx.stream_add("sessions.s1.ev", i.to_i64) }
        follower = Tremula::Client.new("127.0.0.1", port)
        spawn { 100.times { |i| ctx.stream_add("sessions.s1.ev", (200 + i).to_i64) } }
        sub = follower.stream_follow("sessions.s1.ev", after: "0-0", buffer_size: 512)
        seen = Array(Tremula::Value).new
        300.times do
          event = sub.receive?(2.seconds) || break
          seen << event.as(Hash(String, Tremula::Value))["payload"]
        end
        seen.should eq (0...300).map(&.to_i64)
        ctx.close
        follower.close
      end
    end

    it "marks the last frame with END_OF_STREAM when the stream is deleted" do
      with_server do |server, port|
        conn = RawConn.new(port)
        server.engine.stream_add("sessions.s1.ev", 1_i64)
        conn.request(3, Tremula::Wire::Request.new("stream.follow", "sessions.s1.ev"))
        conn.read
        conn.request(4, Tremula::Wire::Request.new("del", "sessions.s1"))
        push = [conn.read, conn.read].find!(&.type.push?)
        push.flags.end_of_stream?.should be_true
        value_of(push).as(Hash(String, Tremula::Value))["reason"].should eq "del"
        expect_no_subscriptions(server)
        conn.close
      end
    end

    it "reports changes above the watched path, and by ops without a value to report" do
      with_server do |_, port|
        client = Tremula::Client.new("127.0.0.1", port)
        client.set("s.a.board", opts(x: 1_i64).as(Tremula::Value))
        client.zset_add("s.a.z", "m", 1.0)
        sub = client.watch("s.a")
        follow = client.stream_follow("s.a.ev")
        client.call("zset.rem", "s.a.z", ["m".as(Tremula::Value)] of Tremula::Value)
        client.set("other", 1_i64)
        client.set("s", 1_i64)
        client.call("del", "s")
        ops = Array.new(3) { sub.receive?(2.seconds).as(Hash(String, Tremula::Value))["op"] }
        ops.should eq ["zset.rem", "set", "del"]
        # Replacing an ancestor removed the stream.
        follow.receive?(2.seconds).as(Hash(String, Tremula::Value))["reason"].should eq "del"
        client.close
      end
    end

    it "ends a subscription that falls behind instead of leaving a silent gap" do
      broker = Tremula::SubscriptionBroker.new
      gate = Channel(Nil).new
      events = Channel(Tremula::Value).new(64)
      broker.subscribe_watch("s", 1_u64, queue_capacity: 2) do |event|
        gate.receive?
        events.send(event)
      end
      20.times { |i| broker.publish_mutation("s.v", "set", i.to_i64) }
      gate.close
      received = Array(Hash(String, Tremula::Value)).new
      loop do
        received << events.receive.as(Hash(String, Tremula::Value))
        break if received.last["event"] == "closed"
      end
      received.last["reason"].should eq "lagged"
      values = received[0...-1].map(&.["value"])
      values.should eq (0...values.size).map(&.to_i64)
    end
  end

  describe Tremula::Client do
    it "sends every helper's request in the shape the server expects" do
      with_server do |_, port|
        c = Tremula::Client.new("127.0.0.1", port)
        c.set("s.a", opts(n: 1_i64, f: 1.5, b: true).as(Tremula::Value), ttl_s: 60_i64).should be_true
        c.ttl("s.a").should eq 60
        c.expire("s.a", ttl_s: 30_i64).should be_true
        c.persist("s.a").should be_true
        c.pttl("s.a").should eq -1
        c.incr("s.a.n", 4_i64).should eq 5
        c.decr("s.a.n", 2_i64).should eq 3
        c.incr_float("s.a.f", 0.25).should eq 1.75
        c.toggle("s.a.b").should be_false
        c.merge("s.a", opts(m: 1_i64).as(Tremula::Value)).should be_true
        c.get_meta("s.a.n").should_not be_nil
        c.children("s").should eq ["a"]
        c.type("s.a.n").should eq "integer"

        c.list_push("s.a.l", [1_i64, 2_i64] of Tremula::Value).should eq 2
        c.list_push("s.a.l", [0_i64] of Tremula::Value, left: true).should eq 3
        c.list_range("s.a.l").should eq [0_i64, 1_i64, 2_i64]
        c.list_pop("s.a.l").should eq 2_i64
        c.list_len("s.a.l").should eq 2
        c.set_add("s.a.set", ["x", "y"] of Tremula::Value).should eq 2
        c.set_rem("s.a.set", ["y"] of Tremula::Value).should eq 1
        c.set_is_member?("s.a.set", "x").should be_true
        c.set_members("s.a.set").should eq Set{"x".as(Tremula::Value)}
        c.set_card("s.a.set").should eq 1

        id = c.stream_add("s.a.ev", "e", max_len: 10_i64)
        c.stream_len("s.a.ev").should eq 1
        c.stream_range("s.a.ev", count: 5_i64).size.should eq 1
        c.stream_group_create("s.a.ev", "g", "0-0").should be_true
        c.stream_group_read("s.a.ev", "g", "w").size.should eq 1
        c.stream_group_ack("s.a.ev", "g", [id]).should eq 1

        c.zset_add("s.a.z", "m", 2.0).should eq 1
        c.zset_range("s.a.z").size.should eq 1
        c.zset_score("s.a.z", "m").should eq 2.0
        c.zset_rank("s.a.z", "m").should eq 0
        c.bloom_add("s.a.bloom", "i").should eq 1
        c.bloom_exists?("s.a.bloom", "i").should be_true
        c.hll_add("s.a.hll", ["i"] of Tremula::Value).should be_true
        c.hll_count("s.a.hll").should eq 1
        c.ts_add("s.a.ts", 1.0, 1000_i64).should eq [1000_i64, 1.0]
        c.ts_aggregate("s.a.ts", "sum", 1000_i64).should eq [[1000_i64, 1.0] of Tremula::Value]
        c.bit_set("s.a.bits", 3_i64, 1_i64).should eq 0
        c.bit_get("s.a.bits", 3_i64).should eq 1
        c.bit_count("s.a.bits").should eq 1

        lease = c.lease_acquire("s.a.lock", 1000_i64, "me")
        lease["acquired"].should be_true
        renewed = c.lease_renew("s.a.lock", lease["fence"].as(Int64), 1000_i64)
        renewed["renewed"].should be_true
        c.lease_release("s.a.lock", renewed["fence"].as(Int64)).should be_true

        guards = [opts(path: "s.a.n", op: "==", value: 3_i64)]
        c.batch([Tremula::Wire::Request.new("incr", "s.a.n")], guards: guards)["committed"].should be_true
        c.memory_top(1_i64).size.should eq 1

        c.index_create("by_n", "s", "n")["name"].should eq "by_n"
        c.index_query("by_n", 4_i64).should eq ["s.a"]
        c.index_list.size.should eq 1
        c.index_drop("by_n").should be_true

        c.shard_set_depth("tenants", 2).should be_true
        c.shard_rules["tenants"].should eq 2
        c.shard_route("tenants.a.b")["single_shard"].should be_true
        c.live_query("s.a.n").receive?(2.seconds).as(Hash(String, Tremula::Value))["event"].should eq "initial"
        c.exists?("s.a").should be_true
        c.del("s.a").should eq 1
        c.flush.should be_true
        c.close
      end
    end

    it "does not cancel a newer subscription when an ended one is unsubscribed again" do
      with_server do |server, port|
        client = Tremula::Client.new("127.0.0.1", port)
        sub = client.watch("a")
        client.unsubscribe(sub).should be_true
        client.unsubscribe(sub).should be_false
        client.watch("b")
        client.unsubscribe(sub).should be_false
        server.broker.subscription_count.should eq 1
        client.close
      end
    end

    it "keeps working when the application stops reading a subscription" do
      with_server do |_, port|
        client = Tremula::Client.new("127.0.0.1", port)
        sub = client.watch("k", buffer_size: 4)
        50.times { |i| client.set("k", i.to_i64) }
        client.ping.should eq "pong"
        sub.lagged?.should be_true
        client.close
      end
    end

    it "wraps ids at 65535 without touching ids still in use" do
      with_server do |_, port|
        client = Tremula::Client.new("127.0.0.1", port)
        client.set("n", 0_i64)
        sub = client.watch("w")
        requests = Array.new(70_000) { Tremula::Wire::Request.new("incr", "n") }
        client.pipeline(requests).should eq (1_i64..70_000_i64).to_a
        client.set("w", "still here")
        sub.receive?(2.seconds).not_nil!.as(Hash(String, Tremula::Value))["value"].should eq "still here"
        client.unsubscribe(sub).should be_true
        client.close
      end
    end

    it "sends fire-and-forget writes and fails fast once closed" do
      with_server do |_, port|
        client = Tremula::Client.new("127.0.0.1", port)
        10.times { client.send_no_reply("incr", "n") }
        client.get("n").should eq 10_i64
        client.close
        expect_raises(IO::Error) { client.ping }
      end
    end

    it "keeps the connection usable after a fast-path GET raises WRONGTYPE through a scalar" do
      with_server do |_, port|
        client = Tremula::Client.new("127.0.0.1", port)
        client.set("scalar", "hello").should be_true
        expect_raises(Tremula::ClientError, /WRONGTYPE/) { client.get("scalar.child") }
        # Connection framing must stay intact for subsequent commands.
        client.get("scalar").should eq "hello"
        client.ping.should eq "pong"
        client.close
      end
    end

    it "accepts natural Crystal literals and extended helpers on Client" do
      with_server do |_, port|
        client = Tremula::Client.new("127.0.0.1", port)
        client.set("sessions.s1", {
          "user"  => {"id" => 42, "name" => "Ada"},
          "views" => 0,
          "cart"  => [
            {"sku" => "book-1", "qty" => 1},
            {"sku" => "pen-9", "qty" => 3},
          ],
        }, idle_ttl_ms: 60_000_i64).should be_true
        client.get("sessions.s1.user.name").should eq "Ada"
        client.get("sessions.s1.cart[?(@.qty > 1)].sku").should eq ["pen-9"]
        client.zset_add("lb", [{"alice", 100.0}, {"bob", 250.0}]).should eq 2
        client.bloom_add("seen", ["a", "b"], capacity: 1000_i64, error_rate: 0.01).should eq 2
        client.ts_add("m", 12.5, max_len: 10_i64).size.should eq 2
        client.expire("sessions.s1", idle_ttl_ms: 30_000_i64).should be_true
        client.close
      end
    end
  end

  describe "path syntax" do
    it "addresses UUID, hex, numeric and hyphenated keys everywhere" do
      engine = Tremula::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})
      disp = Tremula::Commands::Dispatcher.new(engine)
      engine.index_create("by_email", "sessions", "email")
      ids = ["550e8400-e29b-41d4-a716-446655440000", "9f8a2c", "42", "-x", "a-b"]
      ids.each do |id|
        doc = opts(email: "#{id}@x", cart: [opts(qty: 2_i64).as(Tremula::Value)] of Tremula::Value)
        disp.execute(Tremula::Wire::Request.new("set", "sessions.#{id}", doc)).should be_true
        engine.get("sessions.#{id}.email").should eq "#{id}@x"
        engine.get("sessions.#{id}.cart[0].qty").should eq 2_i64
        engine.get("sessions.#{id}.cart[?(@.qty > 1)].qty").should eq [2_i64]
        engine.index_query("by_email", "#{id}@x").should eq ["sessions.#{id}"]
      end
      engine.children("sessions").should eq ids.sort
    end

    it "accepts simple keys before a bracket, and keeps recursive descent recursive" do
      engine = Tremula::Engine.new
      engine.set("my-list", [7_i64.as(Tremula::Value)] of Tremula::Value)
      engine.get("my-list[0]").should eq 7_i64
      engine.set("r.a", opts(b: opts(name: "deep")))
      engine.get("r.a..name").should eq ["deep"]
    end

    it "rejects paths deeper than the documented limit" do
      engine = Tremula::Engine.new
      expect_raises(Tremula::InvalidPathError) { engine.set((["a"] * 200).join("."), 1_i64) }
    end
  end

  describe "binary path plans and prepared handles" do
    it "executes KEY_ONLY binary IR via the zero-copy fast path and complex parameterized plans" do
      with_server do |_, port|
        client = Tremula::Client.new("127.0.0.1", port)

        # KEY_ONLY binary IR: set, zero-copy get, zero-copy incr
        counter_plan = Pathological::Plan.compile("sessions.s1.hits")
        client.set(counter_plan, 10_i64).should be_true
        client.get(counter_plan).should eq 10_i64
        client.incr(counter_plan).should eq 11_i64
        client.get(counter_plan).should eq 11_i64

        # Parameterized filter plan compiled ahead-of-time on the client
        client.set("sessions.s1.cart", [
          opts(sku: "apple", qty: 1_i64, active: true).as(Tremula::Value),
          opts(sku: "laptop", qty: 4_i64, active: true).as(Tremula::Value),
          opts(sku: "mouse", qty: 9_i64, active: false).as(Tremula::Value),
        ] of Tremula::Value).should be_true

        filter_plan = Pathological::Plan.compile("sessions.$0.cart[?(@.qty > $1 && @.active == true)].sku")
        client.get(filter_plan, params: ["s1".as(Tremula::Value), 2_i64.as(Tremula::Value)]).should eq ["laptop"]
        client.get(filter_plan, params: ["s1".as(Tremula::Value), 0_i64.as(Tremula::Value)]).should eq ["apple", "laptop"]

        # Connection-scoped path.prepare returns a 6-byte "PH" handle reusable across requests
        handle = client.prepare_path("sessions.$0.cart[?(@.qty > $1 && @.active == true)].sku")
        handle.size.should eq 6
        handle[0, 2].should eq "PH".to_slice
        client.get(handle, params: ["s1".as(Tremula::Value), 2_i64.as(Tremula::Value)]).should eq ["laptop"]

        # Arbitrary keys with dots/brackets and path-injection resistance
        weird_plan = Pathological.builder.key("sessions").key("s1").key("a.b[0]").build
        client.set(weird_plan, "safe").should be_true
        client.get(weird_plan).should eq "safe"

        param_key_plan = Pathological::Plan.compile("sessions.s1.$0")
        client.set(param_key_plan, "literal", params: ["..admin".as(Tremula::Value)]).should be_true
        client.get(param_key_plan, params: ["..admin".as(Tremula::Value)]).should eq "literal"

        # Error handling: bogus handle, malformed IR, params on text path
        bogus_handle = Bytes[0x50, 0x48, 0x00, 0x00, 0x00, 0x99]
        expect_raises(Tremula::ClientError, /UNKNOWNPLAN/) { client.get(bogus_handle) }
        expect_raises(Tremula::ClientError, /INVALIDPATH/) { client.get(Bytes[0x00, 0x01, 0x02, 0x03]) }
        expect_raises(Tremula::ClientError, /BADREQUEST/) do
          client.call("get", "sessions.s1.hits", opts: opts(params: ["s1".as(Tremula::Value)] of Tremula::Value))
        end

        client.close
      end
    end

    it "enforces ACLs and segment-level prefix isolation on prepared handles and binary plans" do
      auth = Tremula::Security::AuthManager.new
      auth.add_rule_spec("t:app:pub=rw")
      with_server(auth) do |server, port|
        server.engine.set("secret.key", "hidden")
        client = Tremula::Client.new("127.0.0.1", port)

        # Unauthenticated path.prepare is rejected
        expect_raises(Tremula::ClientError, /NOAUTH/) { client.prepare_path("pub.$0") }

        client.auth("t")
        handle = client.prepare_path("$0.$1")
        client.set(handle, "ok", params: ["pub".as(Tremula::Value), "item".as(Tremula::Value)]).should be_true
        client.get(handle, params: ["pub".as(Tremula::Value), "item".as(Tremula::Value)]).should eq "ok"

        # Binding a disallowed root segment is rejected by ACL
        expect_raises(Tremula::ClientError, /NOPERM/) do
          client.get(handle, params: ["secret".as(Tremula::Value), "key".as(Tremula::Value)])
        end

        # A literal key containing "pub." cannot spoof the "pub" prefix ACL
        spoof_plan = Pathological.builder.key("pub.spoofed").build
        expect_raises(Tremula::ClientError, /NOPERM/) { client.set(spoof_plan, "nope") }

        client.close
      end
    end
  end
end
