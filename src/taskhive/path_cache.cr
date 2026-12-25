require "pathological"
require "./errors"
require "./paths"

module TaskHive
  # Non-thrashing, multi-thread-friendly path parser cache built around:
  # 1. Sharded KeySegment interning (16 buckets) — reuses common static segments
  #    like "sessions", "user", "name", "views", "prefs" without caching full
  #    high-cardinality paths that would thrash at scale.
  # 2. Zero-parser fast-dot path for simple dotted key paths (`a.b.c`).
  # 3. Sharded complex suffix AST cache — reuses parsed `pathological` suffixes
  #    like `cart[?(@.qty > 1)].sku` across all dynamic prefixes (`sessions.<id>`).
  class PathCache
    NUM_BUCKETS         =  16
    MAX_KEYS_PER_BUCKET = 256 # 4,096 total interned static segments
    MAX_SUFFIX_PER_BKT  = 128 # 2,048 total cached suffix ASTs
    MAX_INTERN_KEY_LEN  =  32 # Avoid interning long UUIDs/tokens

    getter fast_dot_hits : Atomic(Int64) = Atomic(Int64).new(0_i64)
    getter segment_hits : Atomic(Int64) = Atomic(Int64).new(0_i64)
    getter suffix_hits : Atomic(Int64) = Atomic(Int64).new(0_i64)
    getter full_parses : Atomic(Int64) = Atomic(Int64).new(0_i64)

    private class KeyBucket
      @map = Hash(String, Pathological::KeySegment).new
      @mutex = Mutex.new
      @full = false

      def fetch_or_create(key : String, max_size : Int32, &on_hit : ->) : Pathological::KeySegment
        # Fast lock-free-friendly check: if bucket is full and key is long, skip mutex
        if @full && key.bytesize > MAX_INTERN_KEY_LEN
          return Pathological::KeySegment.new(key)
        end

        @mutex.synchronize do
          if existing = @map[key]?
            on_hit.call
            return existing
          end

          seg = Pathological::KeySegment.new(key)
          if !@full && key.bytesize <= MAX_INTERN_KEY_LEN
            @map[key] = seg
            @full = true if @map.size >= max_size
          end
          seg
        end
      end

      def size : Int32
        @mutex.synchronize { @map.size }
      end

      def clear : Nil
        @mutex.synchronize do
          @map.clear
          @full = false
        end
      end
    end

    private class SuffixBucket
      @map = Hash(String, Array(Pathological::PathSegment)).new
      @mutex = Mutex.new

      def fetch_or_parse(suffix : String, max_size : Int32, &on_hit : ->) : Array(Pathological::PathSegment)
        cached = @mutex.synchronize { @map[suffix]? }
        if cached
          on_hit.call
          return cached
        end

        parsed = Pathological::PathParser.parse(suffix)
        @mutex.synchronize do
          if @map.size >= max_size
            @map.shift?
          end
          @map[suffix] = parsed
        end
        parsed
      end

      def size : Int32
        @mutex.synchronize { @map.size }
      end

      def clear : Nil
        @mutex.synchronize { @map.clear }
      end
    end

    def initialize
      @key_buckets = Array(KeyBucket).new(NUM_BUCKETS) { KeyBucket.new }
      @suffix_buckets = Array(SuffixBucket).new(NUM_BUCKETS) { SuffixBucket.new }
    end

    def parse(path : String) : Array(Pathological::PathSegment)
      Paths.parse(path) do |keys, expression|
        if expression.empty?
          @fast_dot_hits.add(1_i64)
          next split_simple_keys(keys)
        end

        if keys.empty?
          @full_parses.add(1_i64)
          next Pathological::PathParser.parse(expression)
        end

        # Prefix + cached suffix AST (e.g. `sessions.<uuid>.cart` + `[?(@.qty > 1)].sku`)
        split_simple_keys(keys) + get_or_parse_suffix(expression)
      end
    end

    def clear : Nil
      @key_buckets.each(&.clear)
      @suffix_buckets.each(&.clear)
    end

    def stats : Hash(String, Value)
      interned = @key_buckets.sum(&.size).to_i64
      suffixes = @suffix_buckets.sum(&.size).to_i64
      Hash(String, Value){
        "interned_segments" => interned,
        "suffix_entries"    => suffixes,
        "fast_dot_hits"     => @fast_dot_hits.get,
        "segment_hits"      => @segment_hits.get,
        "suffix_hits"       => @suffix_hits.get,
        "full_parses"       => @full_parses.get,
      }
    end

    private def intern_key(key : String) : Pathological::KeySegment
      bkt = @key_buckets[bucket_for(key)]
      bkt.fetch_or_create(key, MAX_KEYS_PER_BUCKET) { @segment_hits.add(1_i64) }
    end

    private def get_or_parse_suffix(suffix : String) : Array(Pathological::PathSegment)
      bkt = @suffix_buckets[bucket_for(suffix)]
      bkt.fetch_or_parse(suffix, MAX_SUFFIX_PER_BKT) { @suffix_hits.add(1_i64) }
    end

    private def bucket_for(str : String) : Int32
      # Fast hash on first/last bytes + length
      bytes = str.to_slice
      return 0 if bytes.empty?
      h = bytes.size.to_u32 &* 31_u32 &+ bytes[0].to_u32 &+ (bytes[-1].to_u32 << 4)
      (h & (NUM_BUCKETS - 1).to_u32).to_i32
    end

    private def split_simple_keys(path : String) : Array(Pathological::PathSegment)
      count = 1
      bytes = path.to_slice
      bytes.each { |b| count += 1 if b == '.'.ord }

      segs = Array(Pathological::PathSegment).new(count)
      start = 0
      bytes.each_with_index do |b, idx|
        if b == '.'.ord
          segs << intern_key(path.byte_slice(start, idx - start))
          start = idx + 1
        end
      end
      segs << intern_key(path.byte_slice(start, bytes.size - start))
      segs
    end
  end
end
