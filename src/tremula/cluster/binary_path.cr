require "pathological"
require "tremula/paths"
require "tremula/wire/codec"

module Tremula
  module Cluster
    # Writes whose path is a compiled plan (`Wire::Request#plan_bytes`). They are sent to other nodes and
    # recorded with the plan only if text can't say the same.
    module BinaryPath
      extend self

      # Operations that use the segments of a path, so that keys can have any characters.
      ANY_KEY = Set{"set", "merge", "del", "incr", "decr", "get", "exists", "type"}

      # A write that can be passed on and recorded. Raises if there is no way to name its path.
      def portable(request : Wire::Request) : Wire::Request
        segments = request.resolved_segments
        return request if segments.nil? || request.plan_bytes.nil?
        if plain?(segments)
          opts = request.opts.try(&.reject("params"))
          return Wire::Request.new(request.op, request.path, request.value, opts.try(&.empty?) ? nil : opts, resolved_segments: segments).by(request.caller)
        end
        return request if ANY_KEY.includes?(request.op) && segments.all?(Pathological::KeySegment | Pathological::IndexSegment)
        raise InvalidPathError.new("#{request.op} can't use a path whose keys have other characters than those of a text path")
      end

      # Finds out what the path is, if it is a plan. All that comes from a log or another node needs this.
      def resolve(request : Wire::Request) : Wire::Request
        bytes = request.plan_bytes
        return request if bytes.nil? || request.resolved_segments
        plan = Pathological::Plan.decode(bytes)
        params = request.opts.try(&.["params"]?).as?(Array(Value)) || Array(Value).new
        segments = plan.bind(params.map { |value| value.as?(Pathological::ParamValue) })
        Wire::Request.new(request.op, Pathological::Plan.from_segments(segments).to_s, request.value, request.opts, bytes, segments).by(request.caller)
      rescue ex : Pathological::Error
        raise InvalidPathError.new(ex.message || "Invalid binary path plan")
      end

      def decode(payload : Bytes) : Wire::Request
        resolve(Wire::Codec.decode_request(payload))
      end

      # Whether text means the same as these segments.
      def plain?(segments : Array(Pathological::PathSegment)) : Bool
        segments.all? do |segment|
          case segment
          when Pathological::KeySegment   then !segment.key.empty? && segment.key.each_byte.all? { |byte| Paths.key_byte?(byte) }
          when Pathological::IndexSegment then true
          else                                 false
          end
        end
      end
    end
  end
end
