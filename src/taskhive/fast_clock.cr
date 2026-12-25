module TaskHive
  # Coarse-grained atomic clock updated every 2ms by a single background fiber.
  # Eliminates ~1.5M+ `clock_gettime` calls/sec from TTL checks on the hot path.
  # Falls back to `Time.utc` when the ticker isn't started (e.g., deterministic unit specs).
  module FastClock
    @@unix_ms = Atomic(Int64).new(Time.utc.to_unix_ms)
    @@running = Atomic(Bool).new(false)

    def self.start! : Nil
      return if @@running.swap(true)
      @@unix_ms.set(Time.utc.to_unix_ms)
      spawn do
        while @@running.get
          sleep 2.milliseconds
          @@unix_ms.set(Time.utc.to_unix_ms)
        end
      end
    end

    @[AlwaysInline]
    def self.now : Time
      @@running.get ? Time.unix_ms(@@unix_ms.get) : Time.utc
    end
  end
end
