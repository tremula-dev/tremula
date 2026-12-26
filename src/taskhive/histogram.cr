module TaskHive
  # Counts how long something took, for Prometheus.
  class Histogram
    # Upper limits in seconds, for what needs a network or a disk.
    SLOW = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]
    # For what happens in memory.
    FAST = [0.000005, 0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.01, 0.1, 1.0]

    @mutex = Mutex.new
    @counts : Array(Int64)
    @sum = 0.0

    def initialize(@bounds : Array(Float64) = SLOW)
      @counts = Array(Int64).new(@bounds.size + 1, 0_i64)
    end

    def add(span : Time::Span) : Nil
      seconds = span.total_seconds
      index = @bounds.index { |bound| seconds <= bound } || @bounds.size
      @mutex.synchronize do
        @counts[index] += 1
        @sum += seconds
      end
    end

    def count : Int64
      @mutex.synchronize { @counts.sum }
    end

    # Writes the samples. `labels` is something like `operation="get"`, or empty.
    def write(io : IO, name : String, labels : String = "") : Nil
      counts, sum = @mutex.synchronize { {@counts.dup, @sum} }
      before = labels.empty? ? "" : "#{labels},"
      alone = labels.empty? ? "" : "{#{labels}}"
      total = 0_i64
      counts.each_with_index do |count, i|
        total += count
        io << name << "_bucket{" << before << "le=\"" << (@bounds[i]?.try(&.format(decimal_places: 6, only_significant: true, delimiter: "")) || "+Inf") << "\"} " << total << '\n'
      end
      io << name << "_sum" << alone << ' ' << sum << '\n'
      io << name << "_count" << alone << ' ' << total << '\n'
    end
  end
end
