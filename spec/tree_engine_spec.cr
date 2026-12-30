require "./spec_helper"

private def h(pairs : Hash(String, Tremula::Value)) : Tremula::Value
  pairs.as(Tremula::Value)
end

describe Tremula::Engine do
  it "stores nested structures and supports surgical mutations and pathological queries" do
    engine = Tremula::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})

    session = Hash(String, Tremula::Value){
      "user" => Hash(String, Tremula::Value){
        "id"   => 42_i64,
        "name" => "Alice",
      },
      "views" => 10_i64,
      "cart"  => [
        Hash(String, Tremula::Value){"sku" => "book-1", "qty" => 1_i64, "price" => 19.5}.as(Tremula::Value),
        Hash(String, Tremula::Value){"sku" => "pen-2", "qty" => 5_i64, "price" => 2.0}.as(Tremula::Value),
      ] of Tremula::Value,
    }

    engine.set("sessions.s1", session).should be_true

    # Surgical counter increment deep in the tree
    engine.incr_by("sessions.s1.views", 1_i64).should eq 11_i64
    engine.get("sessions.s1.views").should eq 11_i64

    # Surgical update inside an array element
    engine.incr_by("sessions.s1.cart[0].qty", 2_i64).should eq 3_i64
    engine.get("sessions.s1.cart[0].qty").should eq 3_i64

    # Deep merge without clobbering siblings
    engine.merge("sessions.s1", Hash(String, Tremula::Value){
      "user"  => Hash(String, Tremula::Value){"role" => "admin"},
      "prefs" => Hash(String, Tremula::Value){"theme" => "dark"},
    }).should be_true

    engine.get("sessions.s1.user.name").should eq "Alice"
    engine.get("sessions.s1.user.role").should eq "admin"
    engine.get("sessions.s1.prefs.theme").should eq "dark"

    # Pathological queries: wildcards, negative index, filters, multi-select
    engine.get("sessions.s1.cart[*].sku").should eq ["book-1", "pen-2"]
    engine.get("sessions.s1.cart[-1].sku").should eq "pen-2"
    engine.get("sessions.s1.cart[?(@.qty > 3)].sku").should eq ["pen-2"]

    projected = engine.get("sessions.s1.{views,prefs}").as(Hash(String, Tremula::Value))
    projected["views"].should eq 11_i64
    projected["prefs"].as(Hash(String, Tremula::Value))["theme"].should eq "dark"
  end

  it "cascades expiration from parent ownership nodes to all descendants" do
    engine = Tremula::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})
    t0 = Time.utc(2026, 12, 24, 12, 0, 0)

    engine.set("sessions.s1.user.name", "Alice", now: t0)
    engine.set("sessions.s1.csrf", "tok-123", expires_at: t0 + 30.seconds, now: t0)
    engine.expire("sessions.s1", t0 + 60.seconds, now: t0).should be_true

    # Child's effective TTL is its own shorter TTL (30s)
    engine.pttl("sessions.s1.csrf", now: t0).should eq 30_000_i64
    # Sibling without own TTL inherits parent's 60s TTL
    engine.pttl("sessions.s1.user.name", now: t0).should eq 60_000_i64

    # At t0 + 35s: csrf has expired, but parent and user.name are still alive
    t1 = t0 + 35.seconds
    engine.get("sessions.s1.csrf", now: t1).should be_nil
    engine.get("sessions.s1.user.name", now: t1).should eq "Alice"

    # At t0 + 65s: parent expired -> entire subtree is gone
    t2 = t0 + 65.seconds
    engine.get("sessions.s1", now: t2).should be_nil
    engine.get("sessions.s1.user.name", now: t2).should be_nil
    engine.exists?("sessions.s1.user", now: t2).should be_false
    engine.pttl("sessions.s1.user.name", now: t2).should eq -2_i64

    # Active sweep cleans up the heap cleanly
    engine.sweep_expired(now: t2)
    engine.total_expiry_entries.should eq 0
  end

  it "routes ownership subtrees to the same shard and scatters shallower queries" do
    engine = Tremula::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})

    r1 = engine.router.route("sessions.abc.user.name")
    r2 = engine.router.route("sessions.abc.cart[0].qty")
    r3 = engine.router.route("sessions.abc")

    r1.single_shard?.should be_true
    r1.shard_id.should eq r2.shard_id
    r1.shard_id.should eq r3.shard_id
    r1.owner_key.should eq "sessions.abc"

    # Shallower than configured depth 2 -> scatter
    r_parent = engine.router.route("sessions")
    r_parent.single_shard?.should be_false

    # Write multiple sessions across shards and verify scatter-gather reads
    10.times do |i|
      engine.set("sessions.u#{i}.score", i.to_i64)
    end

    engine.children("sessions").size.should eq 10
    all_sessions = engine.get("sessions").as(Hash(String, Tremula::Value))
    all_sessions.size.should eq 10
    all_sessions["u7"].as(Hash(String, Tremula::Value))["score"].should eq 7_i64
  end

  it "supports list and set operations at nested paths" do
    engine = Tremula::Engine.new(shard_count: 2)

    engine.list_push("jobs.queue", ["a".as(Tremula::Value), "b".as(Tremula::Value)], left: false).should eq 2_i64
    engine.list_push("jobs.queue", ["z".as(Tremula::Value)], left: true).should eq 3_i64
    engine.list_range("jobs.queue", 0_i64, -1_i64).should eq ["z", "a", "b"]
    engine.list_pop("jobs.queue", left: true).should eq "z"
    engine.list_len("jobs.queue").should eq 2_i64

    engine.set_add("users.alice.roles", ["editor".as(Tremula::Value), "admin".as(Tremula::Value)]).should eq 2_i64
    engine.set_is_member?("users.alice.roles", "admin").should be_true
    engine.set_card("users.alice.roles").should eq 2_i64
    engine.set_rem("users.alice.roles", ["editor".as(Tremula::Value)]).should eq 1_i64
    engine.set_members("users.alice.roles").should eq Set(Tremula::Value){"admin"}
  end

  it "enforces max_memory with AllKeysLRU eviction at the ownership root level" do
    engine = Tremula::Engine.new(
      shard_count: 1,
      max_memory_bytes: 2600_i64,
      eviction_policy: Tremula::EvictionPolicy::AllKeysLRU
    )

    t0 = Time.utc(2026, 12, 24, 12, 0, 0)
    engine.set("k1.data", "x" * 200, now: t0)
    engine.set("k2.data", "y" * 200, now: t0 + 1.second)
    # Touch k1 so k2 becomes the LRU victim
    engine.get("k1.data", now: t0 + 2.seconds)
    # Insert k3 to trigger eviction, which is up to the dispatcher
    Tremula::Commands::Dispatcher.new(engine).execute(Tremula::Wire::Request.new("set", "k3.data", "z" * 350), now: t0 + 3.seconds)

    engine.exists?("k2.data", now: t0 + 3.seconds).should be_false
    engine.exists?("k1.data", now: t0 + 3.seconds).should be_true
    engine.exists?("k3.data", now: t0 + 3.seconds).should be_true
  end

  it "restores expiry reminders when a batch rolls back" do
    engine = Tremula::Engine.new(shard_count: 1)
    dispatcher = Tremula::Commands::Dispatcher.new(engine)
    t0 = Time.utc(2026, 12, 24, 12, 0, 0)
    engine.set("k.a", "hello", expires_at: t0 + 5.seconds, now: t0)
    # Batch modifies k.a then fails on wrong type, rolling back k.a.
    result = dispatcher.execute(Tremula::Wire::Request.new("batch", value: [
      Tremula::Wire::Request.new("set", "k.a", "changed").to_value,
      Tremula::Wire::Request.new("incr", "k.a").to_value,
    ] of Tremula::Value), now: t0 + 1.second)
    result.should be_a(Tremula::ClientError)
    engine.get("k.a", now: t0 + 2.seconds).should eq "hello"
    swept = Array(String).new
    engine.sweep_expired(t0 + 10.seconds) { |path| swept << path }
    swept.should contain("k.a")
  end

  it "rejects negative/overflowing trim options without mutating streams or time series" do
    engine = Tremula::Engine.new(shard_count: 1)
    t0 = Time.utc(2026, 12, 24, 12, 0, 0)
    engine.stream_add("s", "ok", now: t0)
    expect_raises(Tremula::ClientError, /max_age_ms/) do
      engine.stream_add("s", "bad", max_age_ms: Int64::MIN, now: t0 + 1.second)
    end
    expect_raises(Tremula::ClientError, /max_len/) do
      engine.stream_add("s", "bad2", max_len: -1_i64, now: t0 + 2.seconds)
    end
    engine.stream_len("s", now: t0 + 3.seconds).should eq 1_i64

    engine.ts_add("ts", 1.0, timestamp_ms: 1000_i64, now: t0)
    expect_raises(Tremula::ClientError, /max_age_ms/) do
      engine.ts_add("ts", 2.0, timestamp_ms: 2000_i64, max_age_ms: Int64::MIN, now: t0 + 1.second)
    end
    expect_raises(Tremula::ClientError, /max_len/) do
      engine.ts_add("ts", 3.0, timestamp_ms: 3000_i64, max_len: -5_i64, now: t0 + 2.seconds)
    end
    engine.ts_range("ts", now: t0 + 3.seconds).size.should eq 1
  end

  it "rejects repeated recursive descent queries and bounds query work" do
    engine = Tremula::Engine.new(shard_count: 1)
    nested : Tremula::Value = "leaf"
    20.times { nested = Hash(String, Tremula::Value){"a" => nested} }
    engine.set("r", nested)
    expect_raises(Tremula::ClientError, /recursive descent/) do
      engine.get("r..a..a..a")
    end
  end

  it "validates idle_ttl_ms bounds and clears idle_ttl_ms on fixed expire" do
    engine = Tremula::Engine.new(shard_count: 1)
    t0 = Time.utc(2026, 12, 24, 12, 0, 0)
    expect_raises(Tremula::ClientError, /idle_ttl_ms/) do
      engine.set("k", "v", expires_at: t0 + 10.seconds, idle_ttl_ms: Int64::MAX, now: t0)
    end
    engine.set("k", "v", idle_ttl_ms: 3_600_000_i64, now: t0)
    engine.expire("k", t0 + 10.seconds, now: t0)
    # Reading k must not restore the old 1-hour idle TTL.
    engine.get("k", now: t0 + 5.seconds).should eq "v"
    engine.get("k", now: t0 + 15.seconds).should be_nil

    expect_raises(Tremula::ClientError, /ttl_ms/) { engine.lease_acquire("lock", 0_i64, "owner", now: t0) }
    expect_raises(Tremula::ClientError, /ttl_ms/) { engine.lease_acquire("lock", Int64::MAX, "owner", now: t0) }
    acq = engine.lease_acquire("lock", 5_000_i64, "owner", now: t0)
    fence = acq["fence"].as(Int64).to_u64
    expect_raises(Tremula::ClientError, /ttl_ms/) { engine.lease_renew("lock", fence, 0_i64, now: t0) }
    expect_raises(Tremula::ClientError, /ttl_ms/) { engine.lease_renew("lock", fence, Int64::MAX, now: t0) }
  end

  it "orders sorted-set members with identical score and text deterministically across snapshots" do
    zset = Tremula::Data::SortedSetData.new
    zset.add("1", 1.0)
    zset.add(1_i64, 1.0)
    snap = Tremula::Data::SortedSetData.from_snapshot(zset.to_snapshot)
    zset.range(0, -1).map(&.member).should eq snap.range(0, -1).map(&.member)
  end

  it "honors mkstream: false in stream.group.create" do
    engine = Tremula::Engine.new(shard_count: 1)
    dispatcher = Tremula::Commands::Dispatcher.new(engine)
    result = dispatcher.execute(Tremula::Wire::Request.new(
      "stream.group.create", "missing_stream",
      opts: Hash(String, Tremula::Value){"group" => "g1", "mkstream" => false}
    ))
    result.should be_a(Tremula::ClientError)
    engine.exists?("missing_stream").should be_false
  end

  it "keeps FlatMap inline for 0-2 keys and promotes cleanly to a hash table" do
    map = Tremula::FlatMap(Int64).new
    map.inline?.should be_true
    map.size.should eq 0
    map["a"] = 1_i64
    map.inline?.should be_true
    map["b"] = 2_i64
    map.inline?.should be_true
    map.get_bytes?("a".to_slice).should eq 1_i64
    map.get_bytes?("b".to_slice).should eq 2_i64

    map["a"] = 10_i64
    map.size.should eq 2
    map.delete("a").should eq 10_i64
    map.size.should eq 1
    map["b"].should eq 2_i64

    map["c"] = 3_i64
    map["d"] = 4_i64
    map.inline?.should be_false
    map.size.should eq 3
    map.keys.sort!.should eq ["b", "c", "d"]
    map.delete("c").should eq 3_i64
    map.size.should eq 2
    map.clear
    map.inline?.should be_true
    map.empty?.should be_true
  end

  it "streams NodeCodec CBOR snapshots byte-for-byte identically to Value encoding" do
    engine = Tremula::Engine.new(shard_count: 1)
    t0 = Time.utc(2026, 6, 1, 12, 0, 0)
    engine.set(
      "sessions.s1",
      Hash(String, Tremula::Value){
        "user"  => Hash(String, Tremula::Value){"id" => 1_i64, "name" => "Ada", "role" => "admin"},
        "prefs" => Hash(String, Tremula::Value){"theme" => "dark"},
        "tags"  => Set(Tremula::Value){"vip".as(Tremula::Value), "beta".as(Tremula::Value)},
        "cart"  => [Hash(String, Tremula::Value){"sku" => "book-1", "qty" => 2_i64}.as(Tremula::Value)] of Tremula::Value,
        "raw"   => Bytes[1, 2, 3, 4],
      },
      idle_ttl_ms: 60_000_i64,
      now: t0,
    )
    engine.stream_add("sessions.s1.events", "login", now: t0)
    engine.zset_add("sessions.s1.scores", [{"alice".as(Tremula::Value), 42.5}], now: t0)
    engine.bloom_add("sessions.s1.seen", ["item-1".as(Tremula::Value)], now: t0)
    engine.hll_add("sessions.s1.uniques", ["u1", "u2"] of Tremula::Value, now: t0)
    engine.ts_add("sessions.s1.latency", 1.25, timestamp_ms: 1000_i64, now: t0)

    shard = engine.shards[0]
    via_value = Tremula::Wire::Codec.encode_value(shard.dump)
    io = IO::Memory.new
    shard.dump_cbor(io)
    via_stream = io.to_slice

    # Decode both into fresh shards and verify identical materialized state
    target = Tremula::Shard.new(0, Tremula::MemoryBudget.new(0_i64))
    reader = Tremula::Wire::SliceReader.new(via_stream)
    target.load_cbor(pointerof(reader)) { [] of String }
    Tremula::Wire::Codec.reject_trailing_from!(reader)

    target.dump.should eq shard.dump
    Tremula::Wire::Codec.decode_value(via_stream).should eq Tremula::Wire::Codec.decode_value(via_value)
  end

  it "decodes structured CBOR directly into Node + SlabAllocator on set_dotted_cbor" do
    shard = Tremula::Shard.new(0, Tremula::MemoryBudget.new(0_i64))
    payload = Hash(String, Tremula::Value){
      "user" => Hash(String, Tremula::Value){"name" => "Ada", "null_dropped" => nil},
      "list" => ["x".as(Tremula::Value), nil, 42_i64.as(Tremula::Value)] of Tremula::Value,
    }
    cbor = Tremula::Wire::Codec.encode_value(payload)
    dp = Tremula::DottedPath.try_parse("sessions.s42").not_nil!
    shard.set_dotted_cbor(dp, 2, cbor).should be_true
    got = shard.get_dotted(dp, 2).as(Hash(String, Tremula::Value))
    got["user"].as(Hash(String, Tremula::Value)).should eq({"name" => "Ada"})
    got["list"].as(Array(Tremula::Value)).should eq(["x", 42_i64])
  end
end
