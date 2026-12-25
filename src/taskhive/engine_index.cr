require "./engine"
require "./index"

module TaskHive
  class Engine
    def index_create(name : String, prefix : String, field_path : String, now : Time = Time.utc) : Hash(String, Value)
      index = new_index(name, prefix, field_path)
      # Registered first, so that writes during the backfill are indexed too.
      @indexes.add(index)
      @scatter.each { |shard| rebuild_index(index, shard, now) }
      index.to_value
    end

    # Raises if there can't be such an index.
    def new_index(name : String, prefix : String, field_path : String) : SecondaryIndex
      index = SecondaryIndex.new(name, prefix, field_path)
      unless @router.route("#{index.prefix}.x").single_shard?
        raise InvalidPathError.new("The children of an indexed prefix must be ownership roots or below one")
      end
      index
    end

    # Makes the indexes those defined by `definitions`, each a name, prefix, and field.
    def sync_indexes(definitions : Array({String, String, String}), now : Time = Time.utc) : Nil
      @indexes.all.each do |index|
        @indexes.drop(index.name) unless definitions.includes?({index.name, index.prefix, index.field_path})
      end
      definitions.each do |name, prefix, field|
        index_create(name, prefix, field, now) unless @indexes.get(name)
      end
    end

    def index_drop(name : String) : Bool
      @indexes.drop(name)
    end

    def index_list : Array(Value)
      @indexes.all.map { |index| index.to_value.as(Value) }
    end

    # The paths of the entities whose field equals `field_value`, or a map of path to
    # entity with `include_values`.
    def index_query(name : String, field_value : Value, include_values : Bool = false, now : Time = Time.utc) : Value
      index = @indexes.get(name) || raise ClientError.new("ERR", "Unknown index: #{name.inspect}")
      field = parse_path(index.field_path)
      matches = Hash(String, Value).new

      @scatter.each do |shard|
        index.candidates(shard.id, field_value).each do |entity_path|
          entity = parse_path(entity_path)
          shard.synchronize do
            current = shard.peek(entity + field, now)
            if current == field_value
              matches[entity_path] = include_values ? shard.peek(entity, now) : nil
            else
              index.put(shard.id, entity_path, current)
            end
          end
        end
      end

      paths = matches.keys.sort!
      return paths.map(&.as(Value)) unless include_values
      sorted = Hash(String, Value).new(initial_capacity: paths.size)
      paths.each { |path| sorted[path] = matches[path] }
      sorted
    end

    # Brings the indexes up to date after a change at `path`.
    def maintain_indexes_for(path : String, now : Time = Time.utc) : Nil
      return if @indexes.empty?
      segments = parse_path(path)
      slot = route(segments).slot
      shards = slot ? [@shards[slot]] : @scatter

      @indexes.all.each do |index|
        case entity_path = index.affected_by(segments)
        when String
          # An entity is always in a single slot.
          shard = slot ? @shards[slot] : @shards[@router.route(entity_path).slot.not_nil!]
          index_entity(index, shard, entity_path, now)
        when Nil
          shards.each { |each_shard| rebuild_index(index, each_shard, now) }
        end
      end
    end

    # Indexes everything in `shard` anew.
    def rebuild_indexes(shard : Shard, now : Time) : Nil
      @indexes.all.each { |index| rebuild_index(index, shard, now) }
    end

    private def rebuild_index(index : SecondaryIndex, shard : Shard, now : Time) : Nil
      shard.synchronize do
        index.clear(shard.id)
        shard.child_keys(parse_path(index.prefix), now).each do |key|
          index_entity(index, shard, "#{index.prefix}.#{key}", now)
        end
      end
    end

    private def index_entity(index : SecondaryIndex, shard : Shard, entity_path : String, now : Time) : Nil
      # The lock makes sure that a later write can't be overtaken by this one's result.
      shard.synchronize do
        index.put(shard.id, entity_path, shard.peek(parse_path("#{entity_path}.#{index.field_path}"), now))
      end
    end
  end
end
