require "pathological"
require "tremula/paths"
require "../shard"

module Tremula
  module Objects
    # Where the objects of a class are, such as `sales.*`.
    struct Pattern
      getter text : String
      getter size : Int32
      # Nil matches any key.
      getter keys : Array(String?)

      def initialize(@text : String)
        @keys = @text.split('.').map { |key| key unless key == "*" }
        unless @keys.all? { |key| key.nil? || (!key.empty? && key.each_byte.all? { |byte| Paths.key_byte?(byte) }) }
          raise ArgumentError.new("#{@text.inspect} is not a pattern of keys and *, such as sales.*")
        end
        @size = @keys.size
      end

      # Whether the first segments lead to an object.
      def matches?(segments : Shard::Path) : Bool
        return false if segments.size < @size
        @keys.each_with_index do |key, i|
          segment = segments.unsafe_fetch(i)
          return false unless segment.is_a?(Pathological::KeySegment) && (key.nil? || segment.key == key)
        end
        true
      end

      # Whether the path is that of an object, or can be above or within one.
      def related?(segments : Shard::Path) : Bool
        Math.min(@size, segments.size).times do |i|
          segment = segments.unsafe_fetch(i)
          # From there on, it can be at any depth.
          return true if segment.is_a?(Pathological::RecursiveSegment)
          key = @keys.unsafe_fetch(i)
          return false if key && segment.is_a?(Pathological::KeySegment) && segment.key != key
        end
        true
      end

      # :ditto:
      def related?(path : DottedPath | Pathological::EncodedPath) : Bool
        Math.min(@size, path.size).times do |i|
          key = @keys.unsafe_fetch(i)
          return false if key && !path.segment_eq?(i, key)
        end
        true
      end

      # Whether an object of one can be the same as, or part of, one of the other.
      def overlaps?(other : Pattern) : Bool
        @keys.zip?(other.keys) { |a, b| return false if a && b && a != b }
        true
      end

      # What an object is called: what stands for the last `*`, or the last key.
      def name_of(object : Shard::Path) : String
        index = @keys.rindex(nil) || @size - 1
        object[index].as(Pathological::KeySegment).key
      end

      def_equals_and_hash @text
    end
  end
end
