module TaskHive
  # Pure value-type handle pointing to off-heap memory managed by a Shard's SlabAllocator.
  # Contains zero GC-scanned references — Boehm GC never traces slab payloads.
  struct SlabHandle
    getter ptr : Pointer(UInt8)
    getter len : UInt32
    getter size_class : UInt8
    getter? is_string : Bool

    def initialize(@ptr : Pointer(UInt8), @len : UInt32, @size_class : UInt8, @is_string : Bool)
    end

    # The memory taken for it.
    def reserved_bytes : Int64
      return 0_i64 if @len == 0
      @size_class == SlabAllocator::LARGE_CLASS ? @len.to_i64 + SlabAllocator::LARGE_OVERHEAD : SlabAllocator::SIZE_CLASSES[@size_class].to_i64
    end

    @[AlwaysInline]
    def to_bytes_view : Bytes
      @len > 0 ? Bytes.new(@ptr, @len.to_i32) : Bytes.empty
    end

    def to_value : String | Bytes
      if @is_string
        @len > 0 ? String.new(to_bytes_view) : ""
      else
        @len > 0 ? to_bytes_view.dup : Bytes.empty
      end
    end
  end

  # Memcached-style per-shard off-heap slab allocator backed by `LibC.malloc` slabs and
  # intrusive O(1) free lists (zero GC allocations for free-list nodes). A new slab of
  # a size class has a quarter of the slots that there are, up to 256 KiB, since a node has
  # hundreds of shards, and what is unused in each of them adds up. Slots of a new slab aren't touched before they
  # are needed, so that the system doesn't have to provide the memory earlier.
  #
  # Owned exclusively by a single Shard (synchronized under the shard's mutex),
  # eliminating cross-thread allocator lock contention and keeping cached String/Bytes
  # payloads completely invisible to Boehm GC mark-sweep pauses.
  class SlabAllocator
    MAX_SLAB_BYTES = 256 * 1024
    MIN_SLOTS      = 4
    SIZE_CLASSES   = StaticArray[32, 48, 64, 96, 128, 192, 256, 384, 512, 768, 1024, 1536, 2048, 3072, 4096, 6144, 8192]
    NUM_CLASSES    =     17
    LARGE_CLASS    = 255_u8
    # What a large payload takes besides itself, for malloc and for finding it again.
    LARGE_OVERHEAD = 48_i64

    getter live_bytes : Int64 = 0_i64
    getter slab_count : Int32 = 0

    @free_heads = StaticArray(Pointer(UInt8), NUM_CLASSES).new(Pointer(UInt8).null)
    # How many slots the slabs of each class have together.
    @slots = StaticArray(Int32, NUM_CLASSES).new(0)
    # The part of the newest slab of each class that hasn't been used yet.
    @fresh = StaticArray(Pointer(UInt8), NUM_CLASSES).new(Pointer(UInt8).null)
    @fresh_slots = StaticArray(Int32, NUM_CLASSES).new(0)
    @slabs = Array(Pointer(UInt8)).new
    @large_allocs = Set(Pointer(UInt8)).new

    def alloc(data : Bytes, is_string : Bool = false) : SlabHandle
      len = data.bytesize
      if len == 0
        return SlabHandle.new(Pointer(UInt8).null, 0_u32, 0_u8, is_string)
      end

      sc = class_for(len)
      ptr = if sc == LARGE_CLASS
              raw = LibC.malloc(len.to_u64).as(Pointer(UInt8))
              raise "Out of off-heap memory" if raw.null?
              @large_allocs << raw
              @live_bytes += len.to_i64
              raw
            else
              pop_slot(sc)
            end

      data.copy_to(ptr, len)
      SlabHandle.new(ptr, len.to_u32, sc, is_string)
    end

    def alloc_string(str : String) : SlabHandle
      alloc(str.to_slice, is_string: true)
    end

    def free(handle : SlabHandle) : Nil
      return if handle.ptr.null? || handle.len == 0

      if handle.size_class == LARGE_CLASS
        if @large_allocs.delete(handle.ptr)
          @live_bytes = Math.max(0_i64, @live_bytes - handle.len.to_i64)
          LibC.free(handle.ptr.as(Void*))
        end
      else
        sc = handle.size_class
        # Intrusive free list: store previous head pointer in first 8 bytes of freed slot
        handle.ptr.as(Pointer(Pointer(UInt8))).value = @free_heads[sc]
        @free_heads[sc] = handle.ptr
        @live_bytes = Math.max(0_i64, @live_bytes - SIZE_CLASSES[sc].to_i64)
      end
    end

    def reset! : Nil
      @slabs.each { |p| LibC.free(p.as(Void*)) }
      @slabs.clear
      @large_allocs.each { |p| LibC.free(p.as(Void*)) }
      @large_allocs.clear
      NUM_CLASSES.times do |i|
        @free_heads[i] = Pointer(UInt8).null
        @slots[i] = 0
        @fresh_slots[i] = 0
      end
      @live_bytes = 0_i64
      @slab_count = 0
    end

    def finalize
      reset!
    end

    private def class_for(len : Int32) : UInt8
      NUM_CLASSES.times do |i|
        return i.to_u8 if len <= SIZE_CLASSES[i]
      end
      LARGE_CLASS
    end

    private def pop_slot(sc : UInt8) : Pointer(UInt8)
      head = @free_heads[sc]
      unless head.null?
        @free_heads[sc] = head.as(Pointer(Pointer(UInt8))).value
        @live_bytes += SIZE_CLASSES[sc].to_i64
        return head
      end
      allocate_slab!(sc) if @fresh_slots[sc] == 0
      slot = @fresh[sc]
      @fresh[sc] = slot + SIZE_CLASSES[sc]
      @fresh_slots[sc] -= 1
      @live_bytes += SIZE_CLASSES[sc].to_i64
      slot
    end

    private def allocate_slab!(sc : UInt8) : Nil
      slot_size = SIZE_CLASSES[sc]
      num_slots = (@slots[sc] // 4).clamp(MIN_SLOTS, MAX_SLAB_BYTES // slot_size)
      raw = LibC.malloc((num_slots * slot_size).to_u64).as(Pointer(UInt8))
      raise "Out of off-heap slab memory" if raw.null?
      @slots[sc] += num_slots
      @slabs << raw
      @slab_count += 1
      @fresh[sc] = raw
      @fresh_slots[sc] = num_slots
    end
  end
end
