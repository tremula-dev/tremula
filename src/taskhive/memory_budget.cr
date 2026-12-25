module TaskHive
  enum EvictionPolicy
    NoEviction
    AllKeysLRU
    VolatileTTL
  end

  # Memory accounting shared by all shards of an engine. One budget rather than a share
  # per shard, so that a large ownership root isn't limited by where it happens to live.
  class MemoryBudget
    getter limit : Int64
    getter policy : EvictionPolicy
    @used = Atomic(Int64).new(0_i64)

    def initialize(@limit : Int64 = 0_i64, @policy : EvictionPolicy = EvictionPolicy::NoEviction)
    end

    def used : Int64
      @used.get(:relaxed)
    end

    @[AlwaysInline]
    def add(delta : Int64) : Nil
      @used.add(delta, :relaxed)
    end

    def exceeded? : Bool
      @limit > 0 && used > @limit
    end

    # Whether shards have to keep track of when ownership roots are accessed.
    def track_access? : Bool
      @limit > 0 && @policy.all_keys_lru?
    end
  end
end
