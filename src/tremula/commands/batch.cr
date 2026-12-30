require "../engine"
require "tremula/types"
require "tremula/errors"
require "tremula/wire/codec"
require "tremula/commands/schema"

module Tremula
  module Commands
    # Runs several operations on one slot as if they were one: nothing else sees the
    # state in between, and if one fails, none of them has happened.
    module BatchExecutor
      # The announcements of the operations are added to `events`, because they must not
      # be made before the whole batch has succeeded.
      def self.execute(dispatcher : Dispatcher, request : Wire::Request, now : Time, events : Array(Proc(Nil))) : Hash(String, Value)
        engine = dispatcher.engine
        ops = Schema.batch_ops(request)
        raise ClientError.new("BADREQUEST", "A batch needs at least one operation") if ops.empty?
        guards = request.opts.try(&.["guards"]?).as?(Array(Value)) || Array(Value).new
        shard = engine.shards[slot(engine, request)]

        shard.synchronize do
          guards.each_with_index do |guard, i|
            unless holds?(engine, guard.as(Hash(String, Value)), now)
              return Hash(String, Value){"committed" => false, "failed_guard" => i.to_i64}
            end
          end

          changed = ops.select { |op| Schema.writes?(op) }.map(&.path.not_nil!).uniq!
          begin
            results = Array(Value).new(ops.size)
            shard.attempt do
              ops.each do |op|
                result = dispatcher.execute(op, now: now, events: events)
                raise result if result.is_a?(ClientError)
                results << result.as(Value)
              end
              true
            end
            Hash(String, Value){"committed" => true, "results" => results}
          rescue ex
            events.clear
            changed.each { |path| engine.maintain_indexes_for(path, now) }
            raise ex
          end
        end
      end

      # The slot that all paths of a request are in. Raises if there is no such slot.
      def self.slot(engine : Engine, request : Wire::Request) : Int32
        slot : Int32? = nil
        Schema.each_path(request) do |path|
          route = engine.route(engine.parse_path(path))
          found = route.slot || raise InvalidPathError.new("#{request.op} can't use #{path.inspect}, which is above the ownership roots")
          slot ||= found
          raise ClientError.new("CROSSSLOT", "All paths of one #{request.op} must be in the same slot") unless slot == found
        end
        slot || raise ClientError.new("BADREQUEST", "#{request.op} needs at least one path")
      end

      private def self.holds?(engine : Engine, guard : Hash(String, Value), now : Time) : Bool
        path = guard["path"].as(String)
        expected = guard["value"]?

        case op = guard["op"]?.as?(String) || "exists"
        when "exists"     then engine.exists?(path, now)
        when "not_exists" then !engine.exists?(path, now)
        when "version"    then engine.get_meta(path, now).try(&.["version"]) == expected
        when "=="         then engine.get(path, now) == expected
        when "!="         then engine.get(path, now) != expected
        when "<", "<=", ">", ">="
          actual = ValueHelpers.as_float64(engine.get(path, now))
          limit = ValueHelpers.as_float64(expected)
          return false unless actual && limit
          case op
          when "<"  then actual < limit
          when "<=" then actual <= limit
          when ">"  then actual > limit
          else           actual >= limit
          end
        else
          raise ClientError.new("BADREQUEST", "Unknown guard op: #{op.inspect}")
        end
      end
    end
  end
end
