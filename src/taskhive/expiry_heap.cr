require "pathological"

module TaskHive
  # When to look at a path because the node there may have expired.
  record ExpiryEntry, at : Time, segments : Array(Pathological::PathSegment)

  # Binary min-heap ordered by time. An entry is only a reminder: the node decides
  # whether it has expired, so entries needn't be removed when an expiry changes.
  class ExpiryHeap
    def initialize
      @heap = Array(ExpiryEntry).new
    end

    def size : Int32
      @heap.size
    end

    def clear : Nil
      @heap.clear
    end

    def push(at : Time, segments : Array(Pathological::PathSegment)) : Nil
      @heap << ExpiryEntry.new(at, segments)
      sift_up(@heap.size - 1)
    end

    # Keeps only the entries for which the block returns true.
    def select!(& : ExpiryEntry -> Bool) : Nil
      @heap.select! { |entry| yield entry }
      (@heap.size // 2 - 1).downto(0) { |index| sift_down(index) }
    end

    def peek? : ExpiryEntry?
      @heap.first?
    end

    # Yields all of them, roughly in their order. Only the first one is certain to be the next.
    def each(& : ExpiryEntry ->) : Nil
      @heap.each { |entry| yield entry }
    end

    def pop? : ExpiryEntry?
      return nil if @heap.empty?
      top = @heap[0]
      last = @heap.pop
      unless @heap.empty?
        @heap[0] = last
        sift_down(0)
      end
      top
    end

    private def sift_up(idx : Int32) : Nil
      while idx > 0
        parent = (idx - 1) // 2
        break if @heap[parent].at <= @heap[idx].at
        @heap.swap(parent, idx)
        idx = parent
      end
    end

    private def sift_down(idx : Int32) : Nil
      loop do
        left = 2 * idx + 1
        right = left + 1
        smallest = idx
        smallest = left if left < @heap.size && @heap[left].at < @heap[smallest].at
        smallest = right if right < @heap.size && @heap[right].at < @heap[smallest].at
        break if smallest == idx
        @heap.swap(idx, smallest)
        idx = smallest
      end
    end
  end
end
