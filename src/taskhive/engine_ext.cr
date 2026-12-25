require "./engine"
require "./shard_ext"

module TaskHive
  # Extended Engine operations for Streams, Sorted Sets, Bloom Filters,
  # HyperLogLogs, Time Series, and Bitmaps.
  class Engine
    # --- Streams ---

    def stream_add(
      path : String,
      payload : Value,
      id : Data::StreamId? = nil,
      max_len : Int64? = nil,
      max_age_ms : Int64? = nil,
      now : Time = Time.utc,
    ) : Data::StreamEntry
      shard, segments, owner_key = require_single_shard(path)
      shard.stream_add(segments, payload, id: id, max_len: max_len, max_age_ms: max_age_ms, owner_key: owner_key, now: now)
    end

    def stream_range(
      path : String,
      start_id : Data::StreamId = Data::StreamId::MIN,
      end_id : Data::StreamId = Data::StreamId::MAX,
      count : Int32? = nil,
      now : Time = Time.utc,
    ) : Array(Data::StreamEntry)
      shard, segments, _ = require_single_shard(path)
      shard.stream_range(segments, start_id, end_id, count, now)
    end

    def stream_after(
      path : String,
      after_id : Data::StreamId,
      count : Int32? = nil,
      now : Time = Time.utc,
    ) : Array(Data::StreamEntry)
      shard, segments, _ = require_single_shard(path)
      shard.stream_after(segments, after_id, count, now)
    end

    def stream_len(path : String, now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.stream_len(segments, now)
    end

    def stream_trim(path : String, max_len : Int64? = nil, max_age_ms : Int64? = nil, now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.stream_trim(segments, max_len, max_age_ms, now)
    end

    def stream_group_create(path : String, group : String, start_from : String = "$", mkstream : Bool = true, now : Time = Time.utc) : Bool
      shard, segments, owner_key = require_single_shard(path)
      shard.stream_group_create(segments, group, start_from, mkstream, owner_key, now)
    end

    def stream_group_read(path : String, group : String, consumer : String, count : Int32 = 10, now : Time = Time.utc) : Array(Data::StreamEntry)
      shard, segments, _ = require_single_shard(path)
      shard.stream_group_read(segments, group, consumer, count, now)
    end

    def stream_group_ack(path : String, group : String, ids : Array(Data::StreamId), now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.stream_group_ack(segments, group, ids, now)
    end

    def stream_group_pending(path : String, group : String, consumer : String? = nil, now : Time = Time.utc) : Array(Data::PendingEntry)
      shard, segments, _ = require_single_shard(path)
      shard.stream_group_pending(segments, group, consumer, now)
    end

    # --- Sorted Sets ---

    def zset_add(path : String, entries : Array({Value, Float64}), now : Time = Time.utc) : Int64
      shard, segments, owner_key = require_single_shard(path)
      shard.zset_add(segments, entries, owner_key, now)
    end

    def zset_rem(path : String, members : Array(Value), now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.zset_rem(segments, members, now)
    end

    def zset_score(path : String, member : Value, now : Time = Time.utc) : Float64?
      shard, segments, _ = require_single_shard(path)
      shard.zset_score(segments, member, now)
    end

    def zset_rank(path : String, member : Value, reverse : Bool = false, now : Time = Time.utc) : Int64?
      shard, segments, _ = require_single_shard(path)
      shard.zset_rank(segments, member, reverse, now)
    end

    def zset_range(path : String, start_idx : Int64 = 0_i64, stop_idx : Int64 = -1_i64, reverse : Bool = false, now : Time = Time.utc) : Array(Data::SortedSetData::Item)
      shard, segments, _ = require_single_shard(path)
      shard.zset_range(segments, start_idx, stop_idx, reverse, now)
    end

    def zset_range_by_score(path : String, min : Float64, max : Float64, limit : Int32? = nil, reverse : Bool = false, now : Time = Time.utc) : Array(Data::SortedSetData::Item)
      shard, segments, _ = require_single_shard(path)
      shard.zset_range_by_score(segments, min, max, limit, reverse, now)
    end

    def zset_incr(path : String, member : Value, delta : Float64, now : Time = Time.utc) : Float64
      shard, segments, owner_key = require_single_shard(path)
      shard.zset_incr(segments, member, delta, owner_key, now)
    end

    def zset_card(path : String, now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.zset_card(segments, now)
    end

    def zset_pop(path : String, max : Bool = false, count : Int32 = 1, now : Time = Time.utc) : Array(Data::SortedSetData::Item)
      shard, segments, _ = require_single_shard(path)
      shard.zset_pop(segments, max, count, now)
    end

    # --- Bloom Filters ---

    def bloom_add(
      path : String,
      items : Array(Value),
      capacity : Int64 = Data::BloomFilterData::DEFAULT_CAPACITY,
      error_rate : Float64 = Data::BloomFilterData::DEFAULT_ERROR_RATE,
      now : Time = Time.utc,
    ) : Int64
      shard, segments, owner_key = require_single_shard(path)
      shard.bloom_add(segments, items, capacity: capacity, error_rate: error_rate, owner_key: owner_key, now: now)
    end

    def bloom_exists?(path : String, item : Value, now : Time = Time.utc) : Bool
      shard, segments, _ = require_single_shard(path)
      shard.bloom_exists?(segments, item, now)
    end

    def bloom_info(path : String, now : Time = Time.utc) : Hash(String, Value)?
      shard, segments, _ = require_single_shard(path)
      shard.bloom_info(segments, now)
    end

    # --- HyperLogLog ---

    def hll_add(path : String, items : Array(Value), now : Time = Time.utc) : Bool
      shard, segments, owner_key = require_single_shard(path)
      shard.hll_add(segments, items, owner_key, now)
    end

    def hll_count(path : String, now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.hll_count(segments, now)
    end

    def hll_merge(dest_path : String, source_paths : Array(String), now : Time = Time.utc) : Int64
      shard, segments, owner_key = same_shard(dest_path, source_paths)
      shard.synchronize do
        sources = source_paths.compact_map { |path| shard.hll_snapshot(parse_path(path), now) }
        shard.hll_merge_into(segments, sources, owner_key, now)
      end
    end

    # --- Time Series ---

    def ts_add(
      path : String,
      value : Float64,
      timestamp_ms : Int64? = nil,
      max_age_ms : Int64? = nil,
      max_len : Int64? = nil,
      now : Time = Time.utc,
    ) : Data::TimeSeriesData::Sample
      shard, segments, owner_key = require_single_shard(path)
      shard.ts_add(segments, value, timestamp_ms: timestamp_ms, max_age_ms: max_age_ms, max_len: max_len, owner_key: owner_key, now: now)
    end

    def ts_range(path : String, from_ms : Int64 = Int64::MIN, to_ms : Int64 = Int64::MAX, now : Time = Time.utc) : Array(Data::TimeSeriesData::Sample)
      shard, segments, _ = require_single_shard(path)
      shard.ts_range(segments, from_ms, to_ms, now)
    end

    def ts_latest(path : String, now : Time = Time.utc) : Data::TimeSeriesData::Sample?
      shard, segments, _ = require_single_shard(path)
      shard.ts_latest(segments, now)
    end

    def ts_aggregate(
      path : String,
      agg : String,
      bucket_ms : Int64,
      from_ms : Int64 = Int64::MIN,
      to_ms : Int64 = Int64::MAX,
      now : Time = Time.utc,
    ) : Array(Data::TimeSeriesData::Sample)
      shard, segments, _ = require_single_shard(path)
      shard.ts_aggregate(segments, agg, bucket_ms, from_ms, to_ms, now)
    end

    def ts_len(path : String, now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.ts_len(segments, now)
    end

    # --- Bitmaps (on Bytes) ---

    def bit_get(path : String, offset : Int64, now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.bit_get(segments, offset, now)
    end

    def bit_set(path : String, offset : Int64, value : Int64, now : Time = Time.utc) : Int64
      shard, segments, owner_key = require_single_shard(path)
      shard.bit_set(segments, offset, value, owner_key, now)
    end

    def bit_count(path : String, start_byte : Int64 = 0_i64, end_byte : Int64 = -1_i64, now : Time = Time.utc) : Int64
      shard, segments, _ = require_single_shard(path)
      shard.bit_count(segments, start_byte, end_byte, now)
    end

    def bit_op(op : String, dest_path : String, source_paths : Array(String), now : Time = Time.utc) : Int64
      shard, segments, owner_key = same_shard(dest_path, source_paths)
      shard.synchronize do
        result = Data::Bitmap.bit_op(op, source_paths.map { |path| shard.get_bytes(parse_path(path), now) })
        shard.set(segments, result, owner_key: owner_key, now: now)
        result.bytesize.to_i64
      end
    end

    private def same_shard(dest_path : String, source_paths : Array(String)) : {Shard, Shard::Path, String?}
      target = require_single_shard(dest_path)
      unless source_paths.all? { |path| require_single_shard(path)[0].same?(target[0]) }
        raise ClientError.new("CROSSSLOT", "The sources must be in the same slot as the destination")
      end
      target
    end
  end
end
