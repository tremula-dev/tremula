require "./spec_helper"

describe "Tremula Secondary Indexes" do
  describe "Opt-in Secondary Path Indexes" do
    it "backfills, maintains on mutations, lazily prunes expired entities, and supports value hydration" do
      engine = Tremula::Engine.new(shard_count: 4, depth_rules: {"sessions" => 2})
      disp = Tremula::Commands::Dispatcher.new(engine)
      t0 = Time.utc(2026, 12, 24, 12, 0, 0)

      # Pre-existing documents before index creation
      disp.execute(Tremula::Wire::Request.new("set", "sessions.s1", Hash(String, Tremula::Value){
        "user" => Hash(String, Tremula::Value){"email" => "alice@example.com"},
      }), now: t0)
      disp.execute(Tremula::Wire::Request.new("set", "sessions.s2", Hash(String, Tremula::Value){
        "user" => Hash(String, Tremula::Value){"email" => "bob@example.com"},
      }), now: t0)

      # Opt-in index creation backfills existing documents
      info = disp.execute(Tremula::Wire::Request.new(
        "index.create",
        path: "sessions",
        opts: Hash(String, Tremula::Value){"name" => "by_email", "field" => "user.email"}
      ), now: t0).as(Hash(String, Tremula::Value))
      info["entries"].should eq 2_i64

      # New document automatically indexed
      disp.execute(Tremula::Wire::Request.new("set", "sessions.s3", Hash(String, Tremula::Value){
        "user" => Hash(String, Tremula::Value){"email" => "alice@example.com"},
      }, opts: Hash(String, Tremula::Value){"ttl_ms" => 30_000_i64}), now: t0)

      disp.execute(Tremula::Wire::Request.new(
        "index.query", value: "alice@example.com", opts: Hash(String, Tremula::Value){"name" => "by_email"}
      ), now: t0).should eq ["sessions.s1", "sessions.s3"]

      # Surgical update to indexed field updates the index
      disp.execute(Tremula::Wire::Request.new("set", "sessions.s2.user.email", "alice@example.com"), now: t0)
      disp.execute(Tremula::Wire::Request.new(
        "index.query", value: "alice@example.com", opts: Hash(String, Tremula::Value){"name" => "by_email"}
      ), now: t0).should eq ["sessions.s1", "sessions.s2", "sessions.s3"]

      # Expired session (s3) is lazily pruned on query
      docs = disp.execute(Tremula::Wire::Request.new(
        "index.query",
        value: "alice@example.com",
        opts: Hash(String, Tremula::Value){"name" => "by_email", "include_values" => true}
      ), now: t0 + 45.seconds).as(Hash(String, Tremula::Value))
      docs.keys.sort!.should eq ["sessions.s1", "sessions.s2"]

      # Deleting an entity removes it from the index
      disp.execute(Tremula::Wire::Request.new("del", "sessions.s1"), now: t0 + 45.seconds)
      disp.execute(Tremula::Wire::Request.new(
        "index.query", value: "alice@example.com", opts: Hash(String, Tremula::Value){"name" => "by_email"}
      ), now: t0 + 45.seconds).should eq ["sessions.s2"]
    end
  end
end
