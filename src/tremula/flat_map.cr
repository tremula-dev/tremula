require "random/secure"
require "tremula/key_intern"

module Tremula
  # Compact hash map with String keys that supports zero-allocation lookups
  # directly by raw `Bytes` slices (`get_bytes?(Bytes)`), eliminating per-segment
  # String allocations during dotted path traversal.
  #
  # Maps with 0–2 entries store their key/value/hash pairs inline inside the
  # `FlatMap` object without allocating a backing `Array(Slot(V))`, cutting heap
  # allocations and GC scanning sharply for small leaf maps (e.g. `prefs`, `cart[i]`).
  class FlatMap(V)
    EMPTY     = 0_u8
    OCCUPIED  = 1_u8
    TOMBSTONE = 2_u8

    # :nodoc:
    struct Slot(V)
      property key : String = ""
      property value : V? = nil
      property hash : UInt64 = 0_u64
      property state : UInt8 = 0_u8
    end

    getter size : Int32 = 0
    @used : Int32 = 0 # occupied + tombstones (hash-table mode only)
    @mask : Int32 = 0

    # Inline small-map storage (active while `@slots.nil?`)
    @k0 : String = ""
    @v0 : V? = nil
    @h0 : UInt64 = 0_u64
    @k1 : String = ""
    @v1 : V? = nil
    @h1 : UInt64 = 0_u64

    @slots : Array(Slot(V))? = nil

    # What rebuilding this again would lead to, as long as nothing has changed.
    @rebuilt : Layout(V)? = nil

    def initialize(initial_capacity : Int32 = 0)
      if initial_capacity > 2
        cap = 4
        needed = (initial_capacity * 10) // 7 + 1
        while cap < needed
          cap <<= 1
        end
        @slots = Array(Slot(V)).new(cap) { Slot(V).new }
        @mask = cap - 1
      end
    end

    def empty? : Bool
      @size == 0
    end

    def inline? : Bool
      @slots.nil?
    end

    # Zero-allocation lookup by raw UTF-8 byte slice!
    def get_bytes?(key_bytes : Bytes) : V?
      return if @size == 0
      h = hash_bytes(key_bytes)
      if slots = @slots
        ptr = slots.to_unsafe
        idx = (h & @mask.to_u64).to_i32
        loop do
          slot = ptr[idx]
          case slot.state
          when EMPTY
            return
          when OCCUPIED
            if slot.hash == h && slot.key.to_slice == key_bytes
              return slot.value
            end
          end
          idx = (idx + 1) & @mask
        end
      else
        return @v0 if @h0 == h && @k0.to_slice == key_bytes
        return @v1 if @size == 2 && @h1 == h && @k1.to_slice == key_bytes
        nil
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
      @rebuilt = nil
      key_bytes = key.to_slice
      h = hash_bytes(key_bytes)

      if slots = @slots
        return insert_into_table(slots, key, key_bytes, value, h)
      end

      if @size >= 1 && @h0 == h && @k0.to_slice == key_bytes
        @v0 = value
        return value
      end
      if @size == 2 && @h1 == h && @k1.to_slice == key_bytes
        @v1 = value
        return value
      end

      if @size == 0
        @k0 = KeyIntern.intern(key, h)
        @v0 = value
        @h0 = h
        @size = 1
        return value
      end
      if @size == 1
        @k1 = KeyIntern.intern(key, h)
        @v1 = value
        @h1 = h
        @size = 2
        return value
      end

      slots = promote_to_table!
      insert_into_table(slots, key, key_bytes, value, h)
    end

    def delete(key : String) : V?
      delete_bytes(key.to_slice)
    end

    def delete_bytes(key_bytes : Bytes) : V?
      return if @size == 0
      @rebuilt = nil
      h = hash_bytes(key_bytes)

      if slots = @slots
        ptr = slots.to_unsafe
        idx = (h & @mask.to_u64).to_i32
        loop do
          slot = ptr[idx]
          case slot.state
          when EMPTY
            return
          when OCCUPIED
            if slot.hash == h && slot.key.to_slice == key_bytes
              old = slot.value
              slot.key = ""
              slot.value = nil
              slot.state = TOMBSTONE
              ptr[idx] = slot
              @size -= 1
              return old
            end
          end
          idx = (idx + 1) & @mask
        end
      else
        if @h0 == h && @k0.to_slice == key_bytes
          old = @v0
          if @size == 2
            @k0, @v0, @h0 = @k1, @v1, @h1
            @k1 = ""
            @v1 = nil
            @h1 = 0_u64
            @size = 1
          else
            @k0 = ""
            @v0 = nil
            @h0 = 0_u64
            @size = 0
          end
          return old
        end
        if @size == 2 && @h1 == h && @k1.to_slice == key_bytes
          old = @v1
          @k1 = ""
          @v1 = nil
          @h1 = 0_u64
          @size = 1
          return old
        end
        nil
      end
    end

    # Whether this is the first of two entries, which are in the order in which they were added.
    def first_of_two?(key : String) : Bool
      @slots.nil? && @size == 2 && @k0 == key
    end

    # Adds an entry before the only one.
    def put_first(key : String, value : V) : Nil
      @rebuilt = nil
      if @slots.nil? && @size == 1
        @k1, @v1, @h1 = @k0, @v0, @h0
        @k0, @v0, @h0 = KeyIntern.intern(key, hash_bytes(key.to_slice)), value, hash_bytes(key.to_slice)
        @size = 2
      else
        self[key] = value
      end
    end

    # :nodoc:
    # Everything that is stored, without a copy of the table.
    class Layout(V)
      getter size : Int32
      getter used : Int32
      getter mask : Int32
      getter first : {String, V?, UInt64}
      getter second : {String, V?, UInt64}
      getter slots : Array(Slot(V))?

      def initialize(@size, @used, @mask, @first, @second, @slots)
      end
    end

    # :nodoc:
    def layout : Layout(V)
      Layout(V).new(@size, @used, @mask, {@k0, @v0, @h0}, {@k1, @v1, @h1}, @slots)
    end

    # :nodoc:
    # Goes to how this was stored before or after it was rebuilt, with the same entries. Returns how it was until now.
    def exchange_layout(other : Layout(V), back : Bool) : Layout(V)
      current = layout
      @size, @used, @mask, @slots = other.size, other.used, other.mask, other.slots
      @k0, @v0, @h0 = other.first
      @k1, @v1, @h1 = other.second
      # If a write is refused again and again, not each of them has to rebuild a large table.
      @rebuilt = back ? current : nil
      current
    end

    # :nodoc:
    # Whether writing this key moves what is there already to another table.
    def rebuilds?(fresh : Bool) : Bool
      (slots = @slots) ? full?(slots) : fresh && @size == 2
    end

    # :nodoc:
    def rebuild : Nil
      if rebuilt = @rebuilt
        exchange_layout(rebuilt, back: false)
      else
        (slots = @slots) ? grow!(slots) : promote_to_table!
      end
    end

    # :nodoc:
    # Where in the table a key is, or where it would be added. -1 if there is no table.
    def slot_of(key : String) : Int32
      slots = @slots || return -1
      key_bytes = key.to_slice
      h = hash_bytes(key_bytes)
      ptr = slots.to_unsafe
      idx = (h & @mask.to_u64).to_i32
      first_tombstone = -1
      loop do
        slot = ptr[idx]
        case slot.state
        when EMPTY     then return first_tombstone >= 0 ? first_tombstone : idx
        when TOMBSTONE then first_tombstone = idx if first_tombstone < 0
        else                return idx if slot.hash == h && slot.key.to_slice == key_bytes
        end
        idx = (idx + 1) & @mask
      end
    end

    # :nodoc:
    def slot_at(index : Int32) : Slot(V)
      @slots.not_nil![index]
    end

    # :nodoc:
    # Puts back what was in the table there. Returns what was there until now.
    def exchange_slot(index : Int32, other : Slot(V)) : Slot(V)
      slots = @slots.not_nil!
      current = slots[index]
      slots[index] = other
      @size += (other.state == OCCUPIED ? 1 : 0) - (current.state == OCCUPIED ? 1 : 0)
      @used += (other.state == EMPTY ? 0 : 1) - (current.state == EMPTY ? 0 : 1)
      @rebuilt = nil
      current
    end

    def each(& : String, V ->) : Nil
      return if @size == 0
      if slots = @slots
        ptr = slots.to_unsafe
        slots.size.times do |i|
          slot = ptr[i]
          if slot.state == OCCUPIED
            if v = slot.value
              yield slot.key, v
            end
          end
        end
      else
        if v0 = @v0
          yield @k0, v0
        end
        if @size == 2
          if v1 = @v1
            yield @k1, v1
          end
        end
      end
    end

    def each_value(& : V ->) : Nil
      return if @size == 0
      if slots = @slots
        ptr = slots.to_unsafe
        slots.size.times do |i|
          slot = ptr[i]
          if slot.state == OCCUPIED
            if v = slot.value
              yield v
            end
          end
        end
      else
        if v0 = @v0
          yield v0
        end
        if @size == 2
          if v1 = @v1
            yield v1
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
      @rebuilt = nil
      @slots = nil
      @mask = 0
      @size = 0
      @used = 0
      @k0 = ""
      @v0 = nil
      @h0 = 0_u64
      @k1 = ""
      @v1 = nil
      @h1 = 0_u64
    end

    private def promote_to_table! : Array(Slot(V))
      slots = Array(Slot(V)).new(8) { Slot(V).new }
      @slots = slots
      @mask = 7
      @size = 0
      @used = 0

      if v0 = @v0
        reinsert(slots, @k0, v0, @h0)
      end
      if v1 = @v1
        reinsert(slots, @k1, v1, @h1)
      end
      @k0 = ""
      @v0 = nil
      @h0 = 0_u64
      @k1 = ""
      @v1 = nil
      @h1 = 0_u64
      slots
    end

    private def insert_into_table(slots : Array(Slot(V)), key : String, key_bytes : Bytes, value : V, h : UInt64) : V
      slots = grow!(slots) if full?(slots)

      ptr = slots.to_unsafe
      idx = (h & @mask.to_u64).to_i32
      first_tombstone = -1

      loop do
        slot = ptr[idx]
        case slot.state
        when EMPTY
          target = first_tombstone >= 0 ? first_tombstone : idx
          t = ptr[target]
          @used += 1 if t.state == EMPTY
          t.key = KeyIntern.intern(key, h)
          t.value = value
          t.hash = h
          t.state = OCCUPIED
          ptr[target] = t
          @size += 1
          return value
        when TOMBSTONE
          first_tombstone = idx if first_tombstone < 0
        when OCCUPIED
          if slot.hash == h && slot.key.to_slice == key_bytes
            slot.value = value
            ptr[idx] = slot
            return value
          end
        end
        idx = (idx + 1) & @mask
      end
    end

    private def full?(slots : Array(Slot(V))) : Bool
      (@used + 1) * 10 >= slots.size * 7
    end

    private def grow!(old_slots : Array(Slot(V))) : Array(Slot(V))
      new_cap = old_slots.size << 1
      # If mostly tombstones, keep same capacity and just rehash cleanly
      if @size * 4 < old_slots.size && old_slots.size > 4
        new_cap = old_slots.size
      end

      slots = Array(Slot(V)).new(new_cap) { Slot(V).new }
      @slots = slots
      @mask = new_cap - 1
      @size = 0
      @used = 0

      old_slots.each do |slot|
        next unless slot.state == OCCUPIED
        if v = slot.value
          reinsert(slots, slot.key, v, slot.hash)
        end
      end
      slots
    end

    private def reinsert(slots : Array(Slot(V)), key : String, value : V, h : UInt64) : Nil
      ptr = slots.to_unsafe
      idx = (h & @mask.to_u64).to_i32
      loop do
        slot = ptr[idx]
        if slot.state == EMPTY
          slot.key = key
          slot.value = value
          slot.hash = h
          slot.state = OCCUPIED
          ptr[idx] = slot
          @size += 1
          @used += 1
          return
        end
        idx = (idx + 1) & @mask
      end
    end

    @[AlwaysInline]
    private def hash_bytes(bytes : Bytes) : UInt64
      KeyIntern.hash_bytes(bytes)
    end
  end
end
