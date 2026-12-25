module TaskHive
  # Compact open-addressing hash map with String keys that supports zero-allocation
  # lookups directly by raw `Bytes` slices (`get_bytes?(Bytes)`), eliminating
  # per-segment String allocations during dotted path traversal.
  class FlatMap(V)
    EMPTY     = 0_u8
    OCCUPIED  = 1_u8
    TOMBSTONE = 2_u8

    private struct Slot(V)
      property key : String = ""
      property value : V? = nil
      property hash : UInt64 = 0_u64
      property state : UInt8 = 0_u8
    end

    getter size : Int32 = 0
    @used : Int32 = 0 # occupied + tombstones
    @mask : Int32 = 0
    @slots : Array(Slot(V))

    def initialize(initial_capacity : Int32 = 4)
      cap = 4
      needed = Math.max(4, (initial_capacity * 10) // 7 + 1)
      while cap < needed
        cap <<= 1
      end
      @slots = Array(Slot(V)).new(cap) { Slot(V).new }
      @mask = cap - 1
    end

    def empty? : Bool
      @size == 0
    end

    # Zero-allocation lookup by raw UTF-8 byte slice!
    def get_bytes?(key_bytes : Bytes) : V?
      return nil if @size == 0
      h = fnv1a(key_bytes)
      idx = (h & @mask.to_u64).to_i32
      loop do
        slot = @slots.to_unsafe[idx]
        case slot.state
        when EMPTY
          return nil
        when OCCUPIED
          if slot.hash == h && slot.key.to_slice == key_bytes
            return slot.value
          end
        end
        idx = (idx + 1) & @mask
      end
    end

    def []?(key : String) : V?
      get_bytes?(key.to_slice)
    end

    def [](key : String) : V
      if v = self[key]?
        v
      else
        raise KeyError.new("Missing key: #{key.inspect}")
      end
    end

    def has_key?(key : String) : Bool
      !get_bytes?(key.to_slice).nil?
    end

    def []=(key : String, value : V) : V
      grow! if (@used + 1) * 10 >= @slots.size * 7

      key_bytes = key.to_slice
      h = fnv1a(key_bytes)
      idx = (h & @mask.to_u64).to_i32
      first_tombstone = -1

      loop do
        slot = @slots.to_unsafe[idx]
        case slot.state
        when EMPTY
          target = first_tombstone >= 0 ? first_tombstone : idx
          t = @slots.to_unsafe[target]
          @used += 1 if t.state == EMPTY
          t.key = key
          t.value = value
          t.hash = h
          t.state = OCCUPIED
          @slots.to_unsafe[target] = t
          @size += 1
          return value
        when TOMBSTONE
          first_tombstone = idx if first_tombstone < 0
        when OCCUPIED
          if slot.hash == h && slot.key.to_slice == key_bytes
            slot.value = value
            @slots.to_unsafe[idx] = slot
            return value
          end
        end
        idx = (idx + 1) & @mask
      end
    end

    def delete(key : String) : V?
      delete_bytes(key.to_slice)
    end

    def delete_bytes(key_bytes : Bytes) : V?
      return nil if @size == 0
      h = fnv1a(key_bytes)
      idx = (h & @mask.to_u64).to_i32
      loop do
        slot = @slots.to_unsafe[idx]
        case slot.state
        when EMPTY
          return nil
        when OCCUPIED
          if slot.hash == h && slot.key.to_slice == key_bytes
            old = slot.value
            slot.key = ""
            slot.value = nil
            slot.state = TOMBSTONE
            @slots.to_unsafe[idx] = slot
            @size -= 1
            return old
          end
        end
        idx = (idx + 1) & @mask
      end
    end

    def each(& : String, V ->) : Nil
      return if @size == 0
      ptr = @slots.to_unsafe
      @slots.size.times do |i|
        slot = ptr[i]
        if slot.state == OCCUPIED
          if v = slot.value
            yield slot.key, v
          end
        end
      end
    end

    def each_value(& : V ->) : Nil
      return if @size == 0
      ptr = @slots.to_unsafe
      @slots.size.times do |i|
        slot = ptr[i]
        if slot.state == OCCUPIED
          if v = slot.value
            yield v
          end
        end
      end
    end

    def keys : Array(String)
      res = Array(String).new(@size)
      each { |k, _| res << k }
      res
    end

    def clear : Nil
      @slots = Array(Slot(V)).new(4) { Slot(V).new }
      @mask = 3
      @size = 0
      @used = 0
    end

    private def grow! : Nil
      new_cap = @slots.size << 1
      # If mostly tombstones, keep same capacity and just rehash cleanly
      if @size * 4 < @slots.size && @slots.size > 4
        new_cap = @slots.size
      end

      old_slots = @slots
      @slots = Array(Slot(V)).new(new_cap) { Slot(V).new }
      @mask = new_cap - 1
      @size = 0
      @used = 0

      old_slots.each do |slot|
        next unless slot.state == OCCUPIED
        if v = slot.value
          reinsert(slot.key, v, slot.hash)
        end
      end
    end

    private def reinsert(key : String, value : V, h : UInt64) : Nil
      idx = (h & @mask.to_u64).to_i32
      loop do
        slot = @slots.to_unsafe[idx]
        if slot.state == EMPTY
          slot.key = key
          slot.value = value
          slot.hash = h
          slot.state = OCCUPIED
          @slots.to_unsafe[idx] = slot
          @size += 1
          @used += 1
          return
        end
        idx = (idx + 1) & @mask
      end
    end

    @[AlwaysInline]
    private def fnv1a(bytes : Bytes) : UInt64
      h = 14695981039346656037_u64
      ptr = bytes.to_unsafe
      i = 0
      n = bytes.bytesize
      while i < n
        h ^= ptr[i].to_u64
        h &*= 1099511628211_u64
        i += 1
      end
      h
    end
  end
end
