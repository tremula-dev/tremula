require "./node"

module Tremula
  module Cluster
    # What the rest of the server asks gates.
    class Node
      # Those that are attached, even if this node lacks them.
      def gates : Array(Objects::Gate)
        @classes.gates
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

      # The part of an event that somebody who watches `watched` may see, or nil. Raises `Slot::Ended` if they can't go on.
      def visible_change(watched : String, event : Value, caller : Wire::Request::Caller) : Value
        return event unless (caller.user? || caller.unknown?) && watchful?
        # Another node doesn't have to say who follows before there are gates. Now it has to.
        raise Slot::Ended.new("node_lost") if caller.unknown?
        fields = event.as?(Hash(String, Value))
        path = fields["path"]?.as?(String) if fields && fields["event"]? == "change"
        return event if fields.nil? || path.nil?
        # Above the slots, there is nobody who could say whether all of it may be seen.
        id = slot_of(path) || return fields.reject("value")
        @slots[id].visible_change(watched, path, fields, caller, FastClock.now)
      end

      # Raises `Slot::Ended` if somebody who follows a stream may not see this any more.
      def check_entry(path : String, event : Value, caller : Wire::Request::Caller) : Nil
        return unless (caller.user? || caller.unknown?) && watchful?
        fields = event.as(Hash(String, Value))
        return unless fields["event"]? == "entry"
        slot_of(path).try { |id| @slots[id].visible_entry?(path, Data::StreamId.parse(fields["id"].as(String)), fields["payload"]?, caller, FastClock.now) }
      end

      # Raises unless `caller` may follow a stream. Returns the entries after `after`.
      def follow_stream(path : String, after : Data::StreamId?, caller : Wire::Request::Caller) : Array(Data::StreamEntry)
        id = slot_of(path)
        return @slots[id].follow_stream(path, after, caller, FastClock.now) if id
        after ? @engine.stream_after(path, after) : Array(Data::StreamEntry).new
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
        plugins = opts["plugins"]?.as?(Array(Value)).try(&.map { |digest| digest.as?(String) || raise ClientError.new("BADREQUEST", "Plugins are given by their digests") })
        if id = opts["slot"]?.as?(Int64)
          raise ClientError.new("BADREQUEST", "There is no slot #{id}") unless 0 <= id < @slots.size
          term, version = opts["term"]?.as?(Int64), opts["since"]?.as?(Int64)
          since = {term, version.to_u64} if term && version && version >= 0
          return check_slot(@slots[id.to_i32], path, opts["after"]?.as?(String), examples.to_i32, plugins, since, forwarded)
        end
        return Summary.new.to_value if @manifest.plugins.empty? && plugins.nil?
        only = slot_of(path)
        check_slots(only ? [@slots[only]] : @slots, path, examples, plugins).to_value
      end

      # What gates have said about what is there.
      private class Summary
        getter checked = 0_i64
        getter refused = 0_i64
        getter failed = 0_i64
        getter problems = Array(Value).new
        # The term and version of each slot before it was checked.
        getter seen = Hash(Int32, {Int64, UInt64}).new
        # Why there is more that couldn't be checked.
        property problem : String?

        def add(part : Hash(String, Value)) : Nil
          @checked += part["checked"].as(Int64)
          @refused += part["refused"].as(Int64)
          @failed += part["failed"].as(Int64)
          @problems.concat(part["problems"].as(Array(Value)))
        end

        def fine? : Bool
          @refused == 0 && @failed == 0
        end

        def to_value : Value
          result = Hash(String, Value){"checked" => @checked, "refused" => @refused, "failed" => @failed, "problems" => @problems}
          @problem.try { |problem| result["incomplete"] = problem }
          result
        end
      end

      # With `plugins`, these are asked, whether they are attached or not. With `before`, only what has changed since then
      # is checked.
      private def check_slots(slots : Array(Slot), path : String, examples : Int64, plugins : Array(String)? = nil, before : Summary? = nil, summary = Summary.new) : Summary
        slots.each do |slot|
          after : String? = nil
          loop do
            part = check_slot(slot, path, after, (examples - summary.problems.size).to_i32, plugins, before.try(&.seen[slot.id]?), false).as(Hash(String, Value))
            summary.add(part)
            summary.seen[slot.id] ||= {part["term"].as(Int64), part["version"].as(Int64).to_u64}
            break unless after = part["last"].as(String?)
          end
        end
        summary
      end

      # A part of one slot, which its primary has to do.
      private def check_slot(slot : Slot, path : String, after : String?, examples : Int32, plugins : Array(String)?, since : {Int64, UInt64}?, forwarded : Bool) : Value
        deadline = Cluster.clock + @settings.request_timeout.total_milliseconds.to_i64
        loop do
          gates = plugins ? loaded_gates(plugins) : slot.gates
          if gates && slot.writable?
            result = slot.inspect_objects(path, after, GATE_CHECK_BATCH, examples, FastClock.now, gates, since)
            return Hash(String, Value){
              "checked" => result.checked, "refused" => result.refused, "failed" => result.failed, "problems" => result.problems, "last" => result.last,
              "term" => result.term, "version" => result.version.to_i64,
            }
          end
          raise try_again(slot) if forwarded
          opts = Hash(String, Value){"slot" => slot.id.to_i64, "examples" => examples.to_i64}
          opts["after"] = after if after
          opts["plugins"] = plugins.map(&.as(Value)) if plugins
          opts["term"], opts["since"] = since[0], since[1].to_i64 if since
          reached, response, _ = forward(slot, Wire::Request.new("gate.check", path, opts: opts), false)
          raise response if reached && response.is_a?(ClientError)
          return response.as(Value) if reached
          raise try_again(slot) if Cluster.clock > deadline || @closed
          await_change(20.milliseconds)
        end
      end

      # Nil if this node doesn't have all of them.
      private def loaded_gates(plugins : Array(String)) : Array(Objects::Gate)?
        plugins.map { |digest| @loaded[digest]?.try(&.gate) || return }
      end
    end
  end
end
