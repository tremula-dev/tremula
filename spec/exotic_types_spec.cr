require "./spec_helper"

describe "TaskHive Exotic Types" do
  describe "Streams (append-only logs + consumer groups)" do
    it "appends structured entries, enforces retention, and supports consumer groups" do
      engine = TaskHive::Engine.new(shard_count: 4, depth_rules: {"jobs" => 2})
      t0 = Time.utc(2026, 12, 24, 12, 0, 0)

      e1 = engine.stream_add("jobs.b1.logs", Hash(String, TaskHive::Value){"level" => "info", "msg" => "started"}, now: t0)
      e2 = engine.stream_add("jobs.b1.logs", Hash(String, TaskHive::Value){"level" => "warn", "msg" => "retrying"}, now: t0)
      e3 = engine.stream_add("jobs.b1.logs", Hash(String, TaskHive::Value){"level" => "info", "msg" => "done"}, now: t0 + 1.second)

      (e2.id > e1.id).should be_true
      (e3.id > e2.id).should be_true
      engine.stream_len("jobs.b1.logs", now: t0 + 1.second).should eq 3_i64
      engine.type_of("jobs.b1.logs", now: t0 + 1.second).should eq "stream"

      # Consumer group competing consumers
      engine.stream_group_create("jobs.b1.logs", "workers", "0-0", now: t0 + 1.second).should be_true
      batch_a = engine.stream_group_read("jobs.b1.logs", "workers", "worker-1", count: 2, now: t0 + 1.second)
      batch_b = engine.stream_group_read("jobs.b1.logs", "workers", "worker-2", count: 2, now: t0 + 1.second)

      batch_a.size.should eq 2
      batch_b.size.should eq 1
      batch_b[0].id.should eq e3.id

      engine.stream_group_pending("jobs.b1.logs", "workers", now: t0 + 1.second).size.should eq 3
      engine.stream_group_ack("jobs.b1.logs", "workers", [e1.id, e2.id], now: t0 + 1.second).should eq 2_i64
      engine.stream_group_pending("jobs.b1.logs", "workers", now: t0 + 1.second).size.should eq 1

      # Max-len trimming
      engine.stream_trim("jobs.b1.logs", max_len: 2_i64, now: t0 + 1.second).should eq 1_i64
      engine.stream_len("jobs.b1.logs", now: t0 + 1.second).should eq 2_i64

      # Cascading expiration of parent job drops the stream
      engine.expire("jobs.b1", t0 + 10.seconds, now: t0 + 1.second).should be_true
      engine.stream_len("jobs.b1.logs", now: t0 + 15.seconds).should eq 0_i64
    end
  end

  describe "Sorted Sets" do
    it "supports ranked leaderboards, score ranges, increments, and priority pops" do
      engine = TaskHive::Engine.new(shard_count: 2)

      engine.zset_add("games.g1.scores", [
        {"alice".as(TaskHive::Value), 100.0},
        {"bob".as(TaskHive::Value), 250.0},
        {"carol".as(TaskHive::Value), 175.0},
      ]).should eq 3_i64

      engine.type_of("games.g1.scores").should eq "zset"
      engine.zset_card("games.g1.scores").should eq 3_i64
      engine.zset_score("games.g1.scores", "bob").should eq 250.0
      engine.zset_rank("games.g1.scores", "bob", reverse: true).should eq 0_i64

      top2 = engine.zset_range("games.g1.scores", 0_i64, 1_i64, reverse: true)
      top2.map(&.member).should eq ["bob", "carol"]

      engine.zset_incr("games.g1.scores", "alice", 200.0).should eq 300.0
      engine.zset_rank("games.g1.scores", "alice", reverse: true).should eq 0_i64

      mid = engine.zset_range_by_score("games.g1.scores", 150.0, 260.0)
      mid.map(&.member).should eq ["carol", "bob"]

      min_popped = engine.zset_pop("games.g1.scores", max: false, count: 1)
      min_popped.first.member.should eq "carol"
      engine.zset_card("games.g1.scores").should eq 2_i64
    end
  end

  describe "Bloom Filter" do
    it "auto-materializes on first add, scales across layers, and rejects wrong types" do
      engine = TaskHive::Engine.new(shard_count: 2)

      # Materializes directly on first add with a small initial capacity to test scaling
      urls = (1..100).map { |i| "https://example.com/page/#{i}".as(TaskHive::Value) }
      engine.bloom_add("crawlers.c1.visited", urls, capacity: 32_i64, error_rate: 0.001).should eq 100_i64

      urls.all? { |u| engine.bloom_exists?("crawlers.c1.visited", u) }.should be_true
      engine.bloom_exists?("crawlers.c1.visited", "https://example.com/never-visited").should be_false
      engine.type_of("crawlers.c1.visited").should eq "bloom"

      info = engine.bloom_info("crawlers.c1.visited").not_nil!
      (info["layers"].as(Int64) > 1_i64).should be_true

      # Calling bloom_add on an existing non-bloom path raises WRONGTYPE
      engine.set("crawlers.c1.name", "bot")
      expect_raises(TaskHive::WrongTypeError) do
        engine.bloom_add("crawlers.c1.name", ["x".as(TaskHive::Value)])
      end
    end
  end

  describe "HyperLogLog" do
    it "estimates cardinality accurately and merges across shards" do
      engine = TaskHive::Engine.new(shard_count: 4)

      batch1 = (1..1200).map { |i| "user-#{i}".as(TaskHive::Value) }
      batch2 = (801..2000).map { |i| "user-#{i}".as(TaskHive::Value) }

      engine.hll_add("metrics.day1.uniques", batch1).should be_true
      engine.hll_add("metrics.day2.uniques", batch2).should be_true

      c1 = engine.hll_count("metrics.day1.uniques")
      (1140_i64..1260_i64).includes?(c1).should be_true

      merged = engine.hll_merge("metrics.total.uniques", ["metrics.day1.uniques", "metrics.day2.uniques"])
      # True union is 2000 unique users
      (1900_i64..2100_i64).includes?(merged).should be_true
    end
  end

  describe "Time Series" do
    it "stores samples, supports out-of-order inserts, and computes bucket aggregations" do
      engine = TaskHive::Engine.new(shard_count: 2)

      engine.ts_add("hosts.web1.cpu", 20.0, timestamp_ms: 1000_i64)
      engine.ts_add("hosts.web1.cpu", 40.0, timestamp_ms: 1500_i64)
      engine.ts_add("hosts.web1.cpu", 30.0, timestamp_ms: 1200_i64) # out of order
      engine.ts_add("hosts.web1.cpu", 80.0, timestamp_ms: 2100_i64)

      engine.ts_len("hosts.web1.cpu").should eq 4_i64
      engine.ts_latest("hosts.web1.cpu").not_nil!.value.should eq 80.0

      avgs = engine.ts_aggregate("hosts.web1.cpu", "avg", bucket_ms: 1000_i64)
      avgs.size.should eq 2
      avgs[0].timestamp_ms.should eq 1000_i64
      avgs[0].value.should eq 30.0
      avgs[1].timestamp_ms.should eq 2000_i64
      avgs[1].value.should eq 80.0
    end
  end

  describe "Bitmaps on Bytes" do
    it "supports set/get/count and cross-shard bitwise ops" do
      engine = TaskHive::Engine.new(shard_count: 4)

      engine.bit_set("dau.day1", 1_i64, 1_i64).should eq 0_i64
      engine.bit_set("dau.day1", 5_i64, 1_i64).should eq 0_i64
      engine.bit_set("dau.day1", 10_i64, 1_i64).should eq 0_i64

      engine.bit_set("dau.day2", 5_i64, 1_i64).should eq 0_i64
      engine.bit_set("dau.day2", 10_i64, 1_i64).should eq 0_i64
      engine.bit_set("dau.day2", 20_i64, 1_i64).should eq 0_i64

      engine.bit_get("dau.day1", 5_i64).should eq 1_i64
      engine.bit_count("dau.day1").should eq 3_i64

      engine.bit_op("and", "dau.both", ["dau.day1", "dau.day2"])
      engine.bit_count("dau.both").should eq 2_i64
      engine.bit_get("dau.both", 5_i64).should eq 1_i64
      engine.bit_get("dau.both", 1_i64).should eq 0_i64
    end
  end
end
