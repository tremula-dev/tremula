require "slab-allocator"
require "tremula/wire/codec"

module Tremula
  # Pure value-type handle pointing to off-heap memory managed by a Shard's
  # `SlabAllocator` (backed by `Qard/slab-allocator`). Contains zero GC-scanned
  # references — Boehm GC never traces slab payloads.
  struct SlabHandle
    FLAG_STRING = 1_u8

    getter raw : ::SlabAllocator::ByteHandle

    def initialize(@raw : ::SlabAllocator::ByteHandle)
    end

    def initialize(ptr : Pointer(UInt8), len : UInt32, size_class : UInt8, is_string : Bool)
      @raw = ::SlabAllocator::ByteHandle.new(ptr, len, size_class, is_string ? FLAG_STRING : 0_u8)
    end

    @[AlwaysInline]
    def ptr : Pointer(UInt8)
      @raw.ptr
    end

    @[AlwaysInline]
    def len : UInt32
      @raw.len
    end

    @[AlwaysInline]
    def size_class : UInt8
      @raw.size_class
    end

    @[AlwaysInline]
    def is_string? : Bool # ameba:disable Naming/PredicateName
      (@raw.flags & FLAG_STRING) != 0_u8
    end

    @[AlwaysInline]
    def reserved_bytes : Int64
      @raw.reserved_bytes
    end

    @[AlwaysInline]
    def to_bytes_view : Bytes
      @raw.to_bytes_view
    end

    def to_value : String | Bytes
      is_string? ? @raw.to_string : @raw.to_bytes
    end
  end

  # Per-shard off-heap slab allocator backed by `::SlabAllocator::BytePool`.
  class SlabAllocator
    SIZE_CLASSES   = ::SlabAllocator::BytePool::SIZE_CLASSES
    NUM_CLASSES    = ::SlabAllocator::BytePool::NUM_CLASSES
    LARGE_CLASS    = ::SlabAllocator::BytePool::LARGE_CLASS
    LARGE_OVERHEAD = ::SlabAllocator::BytePool::LARGE_OVERHEAD

    @pool = ::SlabAllocator::BytePool.new

    delegate live_bytes, slab_count, reset!, to: @pool

    @[AlwaysInline]
    def alloc(data : Bytes, is_string : Bool = false) : SlabHandle
      SlabHandle.new(@pool.alloc(data, flags: is_string ? SlabHandle::FLAG_STRING : 0_u8))
    end

    @[AlwaysInline]
    def alloc_string(str : String) : SlabHandle
      SlabHandle.new(@pool.alloc_string(str, flags: SlabHandle::FLAG_STRING))
    end

    @[AlwaysInline]
    def free(handle : SlabHandle) : Nil
      @pool.free(handle.raw)
    end

    @[AlwaysInline]
    def class_for_bytes(len : Int32) : UInt8
      @pool.class_for(len)
    end
  end

  module Wire
    module Codec
      # Encodes an off-heap SlabHandle directly to CBOR text or bytes without
      # allocating an intermediate heap String or Bytes copy.
      def self.encode_slab_handle(handle : SlabHandle, io : IO) : Nil
        major = handle.is_string? ? MAJOR_TEXT : MAJOR_BYTES
        write_head(io, major, handle.len.to_u64)
        io.write(handle.to_bytes_view) if handle.len > 0
      end
    end
  end
end
