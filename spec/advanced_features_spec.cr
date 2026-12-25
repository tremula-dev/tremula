require "./spec_helper"

describe "TaskHive Advanced Features & Optimizations" do
  describe TaskHive::PathCache do
    it "interns common key segments and reuses complex suffix ASTs across dynamic prefixes without thrashing" do
      cache = TaskHive::PathCache.new

      # Simple dotted path -> fast-dot path, interns segments
      s1 = cache.parse("sessions.s1.user.name")
      s1.size.should eq 4
      cache.fast_dot_hits.get.should eq 1_i64

      # Second dynamic path reuses interned "sessions", "user", "name" segments
      s2 = cache.parse("sessions.s2.user.name")
      s2.size.should eq 4
      cache.segment_hits.get.should be >= 3_i64

      # Dynamic prefixes with same complex pathological suffix -> suffix cache hit!
      q1 = cache.parse("sessions.u1.cart[?(@.qty > 1)].sku")
      q2 = cache.parse("sessions.u2.cart[?(@.qty > 1)].sku")
      q1.size.should eq q2.size
      cache.suffix_hits.get.should eq 1_i64
    end
  end

  describe "Sliding / Idle TTLs" do
    it "refreshes parent expiration whenever any descendant is accessed" do
      engine = TaskHive::Engine.new(shard_count: 2, depth_rules: {"sessions" => 2})
      t0 = Time.utc(2026, 12, 24, 12, 0, 0)

      engine.set("sessions.s1", Hash(String, TaskHive::Value){
        "user" => Hash(String, TaskHive::Value){"name" => "Alice"},
      }, idle_ttl_ms: 10_000_i64, now: t0)

      # Touch descendant at t0 + 7s -> extends parent expiry to t0 + 17s
      engine.get("sessions.s1.user.name", now: t0 + 7.seconds).should eq "Alice"

      # At t0 + 12s (past original 10s TTL), session is STILL alive because of sliding touch!
      engine.get("sessions.s1.user.name", now: t0 + 12.seconds).should eq "Alice"

      # Idle for > 10s (at t0 + 25s) -> session expires completely
      engine.get("sessions.s1.user.name", now: t0 + 25.seconds).should be_nil
    end
  end

  describe "Leases with Fencing Tokens & Guarded Atomic Batches" do
    it "enforces mutual exclusion, fencing tokens, and atomic owned scratch cleanup" do
      engine = TaskHive::Engine.new(shard_count: 2)
      t0 = Time.utc(2026, 12, 24, 12, 0, 0)

      acq1 = engine.lease_acquire("leases.job_1", ttl_ms: 5000_i64, owner: "worker-a", now: t0)
      acq1["acquired"].should eq true
      fence1 = acq1["fence"].as(Int64).to_u64

      # Attach owned scratch state under the lease
      engine.set("leases.job_1.progress", 50_i64, now: t0)

      # Competing worker cannot acquire while active
      acq2 = engine.lease_acquire("leases.job_1", ttl_ms: 5000_i64, owner: "worker-b", now: t0 + 1.second)
      acq2["acquired"].should eq false
      acq2["owner"].should eq "worker-a"

      # Renew with wrong fence fails; right fence succeeds and advances fence token
      engine.lease_renew("leases.job_1", fence1 + 999_u64, 5000_i64, now: t0 + 2.seconds)["renewed"].should eq false
      renewed = engine.lease_renew("leases.job_1", fence1, 5000_i64, now: t0 + 2.seconds)
      renewed["renewed"].should eq true
      fence2 = renewed["fence"].as(Int64).to_u64
      (fence2 > fence1).should be_true

      # Stale fence cannot release; current fence releases lock + all owned scratch state
      engine.lease_release("leases.job_1", fence1, now: t0 + 3.seconds).should be_false
      engine.lease_release("leases.job_1", fence2, now: t0 + 3.seconds).should be_true
      engine.exists?("leases.job_1.progress", now: t0 + 3.seconds).should be_false
    end

    it "executes guarded atomic multi-path batches and aborts cleanly on failed guards" do
      engine = TaskHive::Engine.new(shard_count: 2, depth_rules: {"accounts" => 2})
      disp = TaskHive::Commands::Dispatcher.new(engine)

      disp.execute(TaskHive::Wire::Request.new("set", "accounts.a1", Hash(String, TaskHive::Value){
        "credits" => 25_i64,
        "active"  => true,
      }))

      # Passing guards: deduct 10 credits, push item, append event atomically
      ok_batch = TaskHive::Wire::Request.new("batch", path: "accounts.a1", value: [
        TaskHive::Wire::Request.new("decr", "accounts.a1.credits", 10_i64).to_value.as(TaskHive::Value),
        TaskHive::Wire::Request.new("list.push", "accounts.a1.items", ["sword".as(TaskHive::Value)]).to_value.as(TaskHive::Value),
        TaskHive::Wire::Request.new("stream.add", "accounts.a1.events", "bought sword").to_value.as(TaskHive::Value),
      ] of TaskHive::Value, opts: Hash(String, TaskHive::Value){
        "guards" => [
          Hash(String, TaskHive::Value){"path" => "accounts.a1.credits", "op" => ">=", "value" => 10_i64}.as(TaskHive::Value),
          Hash(String, TaskHive::Value){"path" => "accounts.a1.active", "op" => "==", "value" => true}.as(TaskHive::Value),
        ] of TaskHive::Value,
      })
      res1 = disp.execute(ok_batch).as(Hash(String, TaskHive::Value))
      res1["committed"].should eq true
      engine.get("accounts.a1.credits").should eq 15_i64
      engine.list_len("accounts.a1.items").should eq 1_i64
      engine.stream_len("accounts.a1.events").should eq 1_i64

      # Failing guard (credits >= 50): zero mutations occur
      fail_batch = TaskHive::Wire::Request.new("batch", path: "accounts.a1", value: [
        TaskHive::Wire::Request.new("decr", "accounts.a1.credits", 50_i64).to_value.as(TaskHive::Value),
      ] of TaskHive::Value, opts: Hash(String, TaskHive::Value){
        "guards" => [
          Hash(String, TaskHive::Value){"path" => "accounts.a1.credits", "op" => ">=", "value" => 50_i64}.as(TaskHive::Value),
        ] of TaskHive::Value,
      })
      res2 = disp.execute(fail_batch).as(Hash(String, TaskHive::Value))
      res2["committed"].should eq false
      res2["failed_guard"].should eq 0_i64
      engine.get("accounts.a1.credits").should eq 15_i64
    end
  end

  describe "Reactive live_query, Prefix ACLs & Observability" do
    it "pushes live_query diffs only on change, enforces prefix ACLs, and reports metrics/memory.top" do
      auth = TaskHive::Security::AuthManager.new
      auth.add_rule_spec("admin-secret:admin:*=rwsa")
      auth.add_rule_spec("app-secret:app:rooms=rws,config=r")

      engine = TaskHive::Engine.new(shard_count: 2)
      server = TaskHive::Server.new("127.0.0.1", 0, engine: engine, auth: auth)
      port = server.port.not_nil!
      spawn server.start
      Fiber.yield

      begin
        client = TaskHive::Client.new("127.0.0.1", port)
        begin
          # Unauthenticated request rejected with NOAUTH
          expect_raises(TaskHive::ClientError, /NOAUTH/) do
            client.get("rooms.lobby")
          end

          # Authenticate as scoped `app` token
          client.auth("app-secret")["name"].should eq "app"

          # Allowed: write under `rooms`
          client.set("rooms.lobby.users", [
            Hash(String, TaskHive::Value){"name" => "Alice", "online" => true}.as(TaskHive::Value),
            Hash(String, TaskHive::Value){"name" => "Bob", "online" => false}.as(TaskHive::Value),
          ] of TaskHive::Value).should be_true

          # Denied: write under read-only `config`
          expect_raises(TaskHive::ClientError, /NOPERM/) do
            client.set("config.flag", true)
          end

          # Reactive live_query: receives initial projection + updates only when projection changes
          lq = client.live_query("rooms.lobby.users[?(@.online == true)].name")
          ev_init = lq.receive?(2.seconds).not_nil!.as(Hash(String, TaskHive::Value))
          ev_init["event"].should eq "initial"
          ev_init["value"].should eq ["Alice"]

          # Toggle Bob online -> projected result changes to ["Alice", "Bob"]
          client.set("rooms.lobby.users[1].online", true)
          ev_upd = lq.receive?(2.seconds).not_nil!.as(Hash(String, TaskHive::Value))
          ev_upd["event"].should eq "update"
          ev_upd["value"].should eq ["Alice", "Bob"]

          client.unsubscribe(lq).should be_true

          # Switch to admin token and check metrics + memory.top
          client.auth("admin-secret")["name"].should eq "admin"
          m = client.metrics
          (m["total_commands"].as(Int64) > 0_i64).should be_true
          m["path_cache"].as(Hash(String, TaskHive::Value))["interned_segments"].as(Int64).should be > 0_i64

          top = client.memory_top(5_i64)
          top.first.as(Hash(String, TaskHive::Value))["prefix"].should eq "rooms"
        ensure
          client.close
        end
      ensure
        server.close
      end
    end
  end
end
