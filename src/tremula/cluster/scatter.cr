require "tremula/types"
require "tremula/errors"

module Tremula
  module Cluster
    # Combines what several nodes found out about their slots, for paths that are above
    # the ownership roots and therefore spread over all slots.
    module Scatter
      # Operations that work on such paths.
      READS  = Set{"get", "exists", "type", "children", "memory.usage", "memory.top", "pttl", "index.query"}
      WRITES = Set{"del", "expire", "persist", "flush"}

      def self.combine(request : Wire::Request, parts : Array(Value)) : Value
        case request.op
        when "get" then parts.reduce(nil.as(Value)) { |all, part| overlay(all, part) }
        when "children"
          texts(parts).uniq!.map(&.as(Value))
        when "exists", "expire", "persist", "flush"
          parts.includes?(true)
        when "del"
          parts.any? { |part| part.as(Int64) > 0 } ? 1_i64 : 0_i64
        when "type"
          parts.find { |part| part != "none" } || "none"
        when "memory.usage"
          found = parts.compact_map(&.as(Int64?))
          found.empty? ? nil : found.sum
        when "memory.top"  then combine_top(parts, request.opts.try(&.["limit"]?).as?(Int64) || 10_i64)
        when "pttl"        then combine_ttl(parts.map(&.as(Int64)))
        when "index.query" then combine_matches(parts)
        else                    raise ClientError.new("ERR", "#{request.op} can't be spread over slots")
        end
      end

      private def self.overlay(all : Value, part : Value) : Value
        if all.is_a?(Hash(String, Value)) && part.is_a?(Hash(String, Value))
          part.each { |key, value| all[key] = overlay(all[key]?, value) }
          all
        elsif all.is_a?(Array(Value)) && part.is_a?(Array(Value))
          all.concat(part)
        else
          part.nil? ? all : part
        end
      end

      # The earliest expiry, or -1 if there is none, or -2 if there is no such path.
      private def self.combine_ttl(parts : Array(Int64)) : Int64
        parts.select { |ttl| ttl >= 0 }.min? || parts.max? || -2_i64
      end

      private def self.combine_top(parts : Array(Value), limit : Int64) : Value
        sums = Hash(String, Int64).new(0_i64)
        parts.each do |part|
          part.as(Array(Value)).each do |raw|
            item = raw.as(Hash(String, Value))
            sums[item["prefix"].as(String)] += item["bytes"].as(Int64)
          end
        end
        sums.to_a.sort_by! { |_, bytes| -bytes }.first(limit.clamp(0, Int32::MAX)).map do |prefix, bytes|
          Hash(String, Value){"prefix" => prefix, "bytes" => bytes}.as(Value)
        end
      end

      private def self.combine_matches(parts : Array(Value)) : Value
        if parts.any?(Hash(String, Value))
          all = Hash(String, Value).new
          parts.each { |part| all.merge!(part.as(Hash(String, Value))) }
          sorted = Hash(String, Value).new
          all.keys.sort!.each { |path| sorted[path] = all[path] }
          sorted
        else
          texts(parts).map(&.as(Value))
        end
      end

      private def self.texts(parts : Array(Value)) : Array(String)
        parts.flat_map { |part| part.as(Array(Value)).map(&.as(String)) }.sort!
      end
    end
  end
end
