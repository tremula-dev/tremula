require "./paths"

module TaskHive
  # Stack-allocated representation of a simple dotted key path (e.g. `sessions.s42.user.name`).
  # Backed by raw UTF-8 `Bytes` (from either a String or a zero-copy wire frame slice),
  # requiring zero heap allocations to parse, route, or traverse.
  struct DottedPath
    MAX_SEGMENTS = 16

    getter bytes : Bytes
    getter size : Int32

    def initialize(
      @bytes : Bytes,
      @offsets : StaticArray(Int32, MAX_SEGMENTS),
      @lengths : StaticArray(Int32, MAX_SEGMENTS),
      @size : Int32,
    )
    end

    def self.try_parse(path : String) : DottedPath?
      try_parse(path.to_slice)
    end

    # Attempts a single-pass stack parse of a simple dotted key path from raw Bytes.
    # Returns nil if empty, > MAX_SEGMENTS, or contains complex pathological syntax.
    def self.try_parse(bytes : Bytes) : DottedPath?
      n = bytes.size
      return nil if n == 0 || bytes.to_unsafe[0] == '.'.ord

      offsets = StaticArray(Int32, MAX_SEGMENTS).new(0)
      lengths = StaticArray(Int32, MAX_SEGMENTS).new(0)
      seg_count = 0
      seg_start = 0
      prev_dot = false

      ptr = bytes.to_unsafe
      i = 0
      while i < n
        b = ptr[i]
        if b == '.'.ord
          return nil if prev_dot || i == n - 1
          return nil if seg_count >= MAX_SEGMENTS
          offsets[seg_count] = seg_start
          lengths[seg_count] = i - seg_start
          seg_count += 1
          seg_start = i + 1
          prev_dot = true
        elsif Paths.key_byte?(b)
          prev_dot = false
        else
          return nil
        end
        i += 1
      end

      return nil if seg_count >= MAX_SEGMENTS
      offsets[seg_count] = seg_start
      lengths[seg_count] = n - seg_start
      seg_count += 1

      new(bytes, offsets, lengths, seg_count)
    end

    @[AlwaysInline]
    def segment_bytes(idx : Int32) : Bytes
      @bytes[@offsets[idx], @lengths[idx]]
    end

    @[AlwaysInline]
    def segment_eq?(idx : Int32, other : String) : Bool
      segment_bytes(idx) == other.to_slice
    end

    @[AlwaysInline]
    def segment_string(idx : Int32) : String
      String.new(segment_bytes(idx))
    end

    @[AlwaysInline]
    def prefix_string(depth : Int32) : String
      last = depth - 1
      String.new(@bytes[0, @offsets[last] + @lengths[last]])
    end

    def to_segments : Array(Pathological::PathSegment)
      segs = Array(Pathological::PathSegment).new(@size)
      @size.times { |i| segs << Pathological::KeySegment.new(segment_string(i)) }
      segs
    end
  end
end
