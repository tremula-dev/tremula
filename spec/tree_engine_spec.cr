require "./spec_helper"

private def h(pairs : Hash(String, TaskHive::Value)) : TaskHive::Value
  pairs.as(TaskHive::Value)
end

describe TaskHive::Engine do
  it "stores nested structures and supports surgical mutations and pathological queries" do
    engine = TaskHive::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})

    session = Hash(String, TaskHive::Value){
      "user" => Hash(String, TaskHive::Value){
        "id"   => 42_i64,
        "name" => "Alice",
      },
      "views" => 10_i64,
      "cart"  => [
        Hash(String, TaskHive::Value){"sku" => "book-1", "qty" => 1_i64, "price" => 19.5}.as(TaskHive::Value),
        Hash(String, TaskHive::Value){"sku" => "pen-2", "qty" => 5_i64, "price" => 2.0}.as(TaskHive::Value),
      ] of TaskHive::Value,
    }

    engine.set("sessions.s1", session).should be_true

    # Surgical counter increment deep in the tree
    engine.incr_by("sessions.s1.views", 1_i64).should eq 11_i64
    engine.get("sessions.s1.views").should eq 11_i64

    # Surgical update inside an array element
    engine.incr_by("sessions.s1.cart[0].qty", 2_i64).should eq 3_i64
    engine.get("sessions.s1.cart[0].qty").should eq 3_i64

    # Deep merge without clobbering siblings
    engine.merge("sessions.s1", Hash(String, TaskHive::Value){
      "user"  => Hash(String, TaskHive::Value){"role" => "admin"},
      "prefs" => Hash(String, TaskHive::Value){"theme" => "dark"},
    }).should be_true

    engine.get("sessions.s1.user.name").should eq "Alice"
    engine.get("sessions.s1.user.role").should eq "admin"
    engine.get("sessions.s1.prefs.theme").should eq "dark"

    # Pathological queries: wildcards, negative index, filters, multi-select
    engine.get("sessions.s1.cart[*].sku").should eq ["book-1", "pen-2"]
    engine.get("sessions.s1.cart[-1].sku").should eq "pen-2"
    engine.get("sessions.s1.cart[?(@.qty > 3)].sku").should eq ["pen-2"]

    projected = engine.get("sessions.s1.{views,prefs}").as(Hash(String, TaskHive::Value))
    projected["views"].should eq 11_i64
    projected["prefs"].as(Hash(String, TaskHive::Value))["theme"].should eq "dark"
  end

  it "cascades expiration from parent ownership nodes to all descendants" do
    engine = TaskHive::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})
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
    engine = TaskHive::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})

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
    all_sessions = engine.get("sessions").as(Hash(String, TaskHive::Value))
    all_sessions.size.should eq 10
    all_sessions["u7"].as(Hash(String, TaskHive::Value))["score"].should eq 7_i64
  end

  it "supports list and set operations at nested paths" do
    engine = TaskHive::Engine.new(shard_count: 2)

    engine.list_push("jobs.queue", ["a".as(TaskHive::Value), "b".as(TaskHive::Value)], left: false).should eq 2_i64
    engine.list_push("jobs.queue", ["z".as(TaskHive::Value)], left: true).should eq 3_i64
    engine.list_range("jobs.queue", 0_i64, -1_i64).should eq ["z", "a", "b"]
    engine.list_pop("jobs.queue", left: true).should eq "z"
    engine.list_len("jobs.queue").should eq 2_i64

    engine.set_add("users.alice.roles", ["editor".as(TaskHive::Value), "admin".as(TaskHive::Value)]).should eq 2_i64
    engine.set_is_member?("users.alice.roles", "admin").should be_true
    engine.set_card("users.alice.roles").should eq 2_i64
    engine.set_rem("users.alice.roles", ["editor".as(TaskHive::Value)]).should eq 1_i64
    engine.set_members("users.alice.roles").should eq Set(TaskHive::Value){"admin"}
  end

  it "enforces max_memory with AllKeysLRU eviction at the ownership root level" do
    engine = TaskHive::Engine.new(
      shard_count: 1,
      max_memory_bytes: 1300_i64,
      eviction_policy: TaskHive::EvictionPolicy::AllKeysLRU
    )

    t0 = Time.utc(2026, 12, 24, 12, 0, 0)
    engine.set("k1.data", "x" * 200, now: t0)
    engine.set("k2.data", "y" * 200, now: t0 + 1.second)
    # Touch k1 so k2 becomes the LRU victim
    engine.get("k1.data", now: t0 + 2.seconds)
    # Insert k3 to trigger eviction, which is up to the dispatcher
    TaskHive::Commands::Dispatcher.new(engine).execute(TaskHive::Wire::Request.new("set", "k3.data", "z" * 350), now: t0 + 3.seconds)

    engine.exists?("k2.data", now: t0 + 3.seconds).should be_false
    engine.exists?("k1.data", now: t0 + 3.seconds).should be_true
    engine.exists?("k3.data", now: t0 + 3.seconds).should be_true
  end
end
