require "hdr-histogram"

module Tremula
  # Lock-free latency histogram backed by `HDRHistogram::ConcurrentHistogram`
  # (`algo-cr/hdr-histogram`), tracking latencies from 1 ns to 60 s with 2
  # significant figures (~1% max relative error) and zero mutexes on recording.
  # Emits both Prometheus cumulative `_bucket`/`_sum`/`_count` series and
  # high-precision percentiles from the same underlying atomic histogram.
  class Histogram
    # Upper limits in seconds, for what needs a network or a disk.
    SLOW = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]
    # For what happens in memory.
    FAST = [0.000005, 0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.01, 0.1, 1.0]

    MAX_TRACKABLE_NS = 60_000_000_000_i64 # 60 seconds

    @hdr : HDRHistogram::ConcurrentHistogram

    def initialize(@bounds : Array(Float64) = SLOW)
      @hdr = HDRHistogram::ConcurrentHistogram.new(1_i64, MAX_TRACKABLE_NS, significant_digits: 2)
    end

    def add(span : Time::Span) : Nil
      @hdr.record_clamped(span.total_nanoseconds.to_i64)
    end

    def count : Int64
      @hdr.total_count
    end

    def snapshot : HDRHistogram::Histogram
      @hdr.snapshot
    end

    # Writes Prometheus `_bucket`, `_sum`, and `_count` lines from a consistent
    # point-in-time HDR snapshot. `labels` is something like `operation="get"`, or empty.
    def write(io : IO, name : String, labels : String = "") : Nil
      snap = @hdr.snapshot
      sum = snap.sum / 1_000_000_000.0
      before = labels.empty? ? "" : "#{labels},"
      alone = labels.empty? ? "" : "{#{labels}}"

      @bounds.each do |bound|
        cumulative = snap.count_at_or_below((bound * 1_000_000_000.0).to_i64)
        io << name << "_bucket{" << before << "le=\"" << bound.format(decimal_places: 6, only_significant: true, delimiter: "") << "\"} " << cumulative << '\n'
      end
      io << name << "_bucket{" << before << "le=\"+Inf\"} " << snap.total_count << '\n'
      io << name << "_sum" << alone << ' ' << sum << '\n'
      io << name << "_count" << alone << ' ' << snap.total_count << '\n'
    end
  end
end
