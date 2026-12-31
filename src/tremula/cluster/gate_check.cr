require "./node"

module Tremula
  module Cluster
    # What the rest of the server asks gates.
    class Node
      # Those of this node, and those that its slots miss.
      def gates : Array(Objects::Gate)
        missing = @slots.flat_map(&.gates.select(Objects::MissingGate)).uniq!(&.key).map(&.as(Objects::Gate))
        @settings.classes.gates + missing
      end

      # Whether any gate wants to know about reads.
      def watchful? : Bool
        @slots.any?(&.watchful?)
      end

      # --- Those who follow changes ---

      # Raises unless `caller` may start to follow changes at `path`.
      def admit_follower(path : String, op : String, caller : Wire::Request::Caller) : Nil
        slot_of(path).try { |id| @slots[id].admit_follower(path, op, caller, FastClock.now) }
      end

      # Whether `caller` may know what is at `path` now.
      def visible?(path : String, op : String, caller : Wire::Request::Caller) : Bool
        id = slot_of(path) || return true
        @slots[id].visible?(path, op, caller, FastClock.now)
      end

      # The part of an event that somebody who watches `watched` may see, or nil.
      def visible_change(watched : String, event : Value, caller : Wire::Request::Caller) : Value
        fields = event.as?(Hash(String, Value))
        path = fields["path"]?.as?(String) if fields && fields["event"]? == "change"
        return event if fields.nil? || path.nil? || visible?(path, "watch", caller)
        # It has replaced what they watch, along with other things.
        fields.reject("value") if watched.starts_with?("#{path}.") && visible?(watched, "watch", caller)
      end

      # --- What is there already ---

      # How many objects of a slot are checked with one request between nodes.
      GATE_CHECK_BATCH = 2_000
      # How many problems are described if the client doesn't say.
      GATE_CHECK_EXAMPLES = 20_i64

      private def check_gates(request : Wire::Request, forwarded : Bool) : Commands::Response
        opts = request.opts || Hash(String, Value).new
        examples = (opts["examples"]?.as?(Int64) || GATE_CHECK_EXAMPLES).clamp(0_i64, 1_000_i64)
        path = request.path || "."
        if id = opts["slot"]?.as?(Int64)
          raise ClientError.new("BADREQUEST", "There is no slot #{id}") unless 0 <= id < @slots.size
          return check_slot(@slots[id.to_i32], path, opts["after"]?.as?(String), examples.to_i32, forwarded)
        end

        only = slot_of(path)
        total = Hash(String, Value){"checked" => 0_i64, "refused" => 0_i64, "failed" => 0_i64, "problems" => Array(Value).new.as(Value)}
        problems = total["problems"].as(Array(Value))
        return total if @manifest.plugins.empty?
        (only ? [@slots[only]] : @slots).each do |slot|
          after : String? = nil
          loop do
            part = check_slot(slot, path, after, (examples - problems.size).to_i32, false).as(Hash(String, Value))
            {"checked", "refused", "failed"}.each { |key| total[key] = total[key].as(Int64) + part[key].as(Int64) }
            problems.concat(part["problems"].as(Array(Value)))
            break unless after = part["last"].as(String?)
          end
        end
        total
      end

      # A part of one slot, which its primary has to do.
      private def check_slot(slot : Slot, path : String, after : String?, examples : Int32, forwarded : Bool) : Value
        deadline = Cluster.clock + @settings.request_timeout.total_milliseconds.to_i64
        loop do
          if slot.writable?
            result = slot.inspect_objects(path, after, GATE_CHECK_BATCH, examples, FastClock.now)
            return Hash(String, Value){
              "checked" => result.checked, "refused" => result.refused, "failed" => result.failed, "problems" => result.problems, "last" => result.last,
            }
          end
          raise try_again(slot) if forwarded
          opts = Hash(String, Value){"slot" => slot.id.to_i64, "examples" => examples.to_i64}
          opts["after"] = after if after
          reached, response, _ = forward(slot, Wire::Request.new("gate.check", path, opts: opts), false)
          raise response if reached && response.is_a?(ClientError)
          return response.as(Value) if reached
          raise try_again(slot) if Cluster.clock > deadline || @closed
          await_change(20.milliseconds)
        end
      end
    end
  end
end
