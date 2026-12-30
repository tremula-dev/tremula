{% if flag?(:linux) && flag?(:gnu) %}
  lib LibC
    fun malloc_trim(pad : SizeT) : Int
  end
{% end %}

lib LibGC
  # Since libgc 8.2.
  fun set_min_bytes_allocd = GC_set_min_bytes_allocd(size : SizeT)
end

module Tremula
  # What the system says about the memory of this process. The limit for the data is only part of it.
  module ProcessMemory
    # The memory that the process has, without files that the system keeps in memory. Nil if the
    # system doesn't tell, which is so everywhere but on Linux.
    def self.used(path : String = "/proc/self/status") : Int64?
      line = File.read_lines(path).find(&.starts_with?("RssAnon:")) || return nil
      line.split[1]?.try(&.to_i64?).try(&.*(1024))
    rescue File::Error | IO::Error
      nil
    end

    # Gives memory that has been freed back to the system. The C library of most Linux systems keeps what isn't
    # at the end of its heap, which is nearly everything after the data of many slots was dropped. Others
    # do this on their own.
    def self.release : Nil
      {% if flag?(:linux) && flag?(:gnu) %}
        LibC.malloc_trim(0)
      {% end %}
    end

    # How much may be allocated until the garbage has to be collected, for a memory limit of the data.
    def self.allowance(max_memory : Int64) : Int64
      Math.max(max_memory // 3, MIN_ALLOWANCE)
    end

    MIN_ALLOWANCE = 64_i64 * 1024 * 1024

    # How much is allocated at least until the garbage is collected again.
    COLLECTION_BYTES = 32_u64 * 1024 * 1024

    # Makes the garbage collector wait for a sensible amount of garbage. By default, that only depends on how much
    # there is to go through, which is very little, because the data is elsewhere. Under load, it would
    # stop everything dozens of times per second for a few megabytes each. Affects the whole process.
    def self.pace_collections : Nil
      LibGC.set_min_bytes_allocd(COLLECTION_BYTES)
    end

    # Collects the garbage if there can be more of it than `allowance`. The collector does that by itself,
    # but how much it waits for depends on what it found the last time. If something large was just being
    # written then, the process would grow to twice its size before the next time.
    def self.tidy(allowance : Int64) : Bool
      return false if GC.prof_stats.bytes_since_gc < allowance
      GC.collect
      true
    end

    # When a container gets more than this, the system ends it. Nil if there is no limit.
    def self.limit(directory : String = "/sys/fs/cgroup") : Int64?
      {"memory.max", "memory/memory.limit_in_bytes"}.each do |name|
        path = File.join(directory, name)
        next unless File.exists?(path)
        limit = File.read(path).strip.to_i64?
        # The older interface has a very large number instead of none.
        return limit if limit && limit < 1_i64 << 60
        return nil
      end
      nil
    rescue File::Error | IO::Error
      nil
    end
  end
end
