require "pathological"
require "tremula/errors"
require "tremula/paths"

module Tremula
  # Thin adapter over `Pathological::PathCache` enforcing `Paths::MAX_SEGMENTS`,
  # converting `Pathological::InvalidPathError` into `Tremula::InvalidPathError`,
  # and exposing cache metrics as `Hash(String, Value)` for `info` / `metrics`.
  class PathCache
    def initialize
      @inner = Pathological::PathCache.new(max_segments: Paths::MAX_SEGMENTS)
    end

    delegate whole_path_hits, prefix_hits, fast_dot_hits, segment_hits, suffix_hits, full_parses, clear, to: @inner

    def parse(path : String) : Array(Pathological::PathSegment)
      @inner.parse(path)
    rescue ex : Pathological::InvalidPathError
      raise InvalidPathError.new(ex.message || "Invalid path: #{path.inspect}")
    end

    def parse_into(path : String, target : Array(Pathological::PathSegment)) : Array(Pathological::PathSegment)
      @inner.parse_into(path, target)
    rescue ex : Pathological::InvalidPathError
      raise InvalidPathError.new(ex.message || "Invalid path: #{path.inspect}")
    end

    def stats : Hash(String, Value)
      out = Hash(String, Value).new(initial_capacity: 8)
      @inner.stats.each { |k, v| out[k] = v }
      out
    end
  end
end
