require "pathological"
require "./errors"

module TaskHive
  # Path syntax shared by the engine, router, indexes, and clients.
  #
  # A path starts with simple keys (`[A-Za-z0-9_-]+`, dot-separated), handled here,
  # optionally followed by a `pathological` expression starting at the first
  # character that isn't part of a simple key. `pathological` identifiers can't start
  # with a digit or contain `-`, which would rule out UUIDs and numeric ids as keys.
  module Paths
    # Bounds tree depth, and therefore recursion when encoding or releasing a tree.
    MAX_SEGMENTS = 128

    @[AlwaysInline]
    def self.key_byte?(byte : UInt8) : Bool
      byte.unsafe_chr.ascii_alphanumeric? || byte == '_'.ord || byte == '-'.ord
    end

    def self.parse(path : String) : Array(Pathological::PathSegment)
      parse(path) do |keys, expression|
        segments = Array(Pathological::PathSegment).new
        keys.split('.') { |key| segments << Pathological::KeySegment.new(key) } unless keys.empty?
        segments.concat(Pathological::PathParser.parse(expression)) unless expression.empty?
        segments
      end
    end

    # The inverse of `parse` for paths of keys and indexes.
    def self.join(segments : Array(Pathological::PathSegment)) : String
      String.build do |io|
        segments.each_with_index do |segment, i|
          io << '.' if i > 0 && segment.is_a?(Pathological::KeySegment)
          case segment
          when Pathological::KeySegment   then io << segment.key
          when Pathological::IndexSegment then io << '[' << segment.index << ']'
          else                                 raise ArgumentError.new("Not a concrete path segment: #{segment}")
          end
        end
      end
    end

    # Yields the simple-key prefix and the remaining expression, either of which may
    # be empty, and validates the segments the block builds from them.
    def self.parse(path : String, & : String, String -> Array(Pathological::PathSegment)) : Array(Pathological::PathSegment)
      return Array(Pathological::PathSegment).new if path.empty? || path == "."

      keys_end, expression_start = split(path.to_slice)
      keys = keys_end == path.bytesize ? path : path.byte_slice(0, keys_end)
      segments = yield keys, path.byte_slice(expression_start)
      if segments.size > MAX_SEGMENTS
        raise InvalidPathError.new("Path has #{segments.size} segments, the limit is #{MAX_SEGMENTS}")
      end
      segments
    rescue ex : Pathological::InvalidPathError
      raise InvalidPathError.new(ex.message || "Invalid path: #{path.inspect}")
    end

    # Returns the end of the leading run of simple keys and the start of the
    # expression after it (`bytes.size` if there is none).
    private def self.split(bytes : Bytes) : {Int32, Int32}
      size = bytes.size
      last_dot = -1
      bytes.each_with_index do |byte, i|
        next if key_byte?(byte)
        if byte == '.'.ord
          # `a..b` is recursive descent: both dots belong to the expression.
          return {Math.max(last_dot, 0), Math.max(last_dot, 0)} if i == last_dot + 1
          last_dot = i
        elsif byte == '['.ord && i > last_dot + 1
          return {i, i}
        else
          return {Math.max(last_dot, 0), last_dot + 1}
        end
      end
      # A trailing dot is left for the expression parser to reject.
      last_dot == size - 1 ? {0, 0} : {size, size}
    end
  end
end
