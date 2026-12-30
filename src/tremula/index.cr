require "sync"
require "pathological"
require "tremula/types"
require "tremula/errors"
require "tremula/paths"

module Tremula
  # Finds the children of a prefix by the value of one of their fields. For example,
  # prefix "sessions" and field "user.email" index each `sessions.<id>` by its
  # `user.email`.
  #
  # Entries are kept per slot, because slots are filled and dropped as a whole. An entry
  # can be out of date if the entity has expired, so results have to be checked.
  class SecondaryIndex
    private class Partition
      getter by_value = Hash(Value, Set(String)).new
      getter by_entity = Hash(String, Value).new
    end

    getter name : String
    getter prefix : String
    getter field_path : String
    getter prefix_keys : Array(String)

    @partitions = Hash(Int32, Partition).new
    @lock = Sync::RWLock.new

    def initialize(@name : String, @prefix : String, @field_path : String)
      @prefix_keys = Paths.parse(@prefix).map do |segment|
        segment.as?(Pathological::KeySegment).try(&.key) || raise InvalidPathError.new("An index prefix must consist of simple keys")
      end
      raise InvalidPathError.new("An index needs a prefix") if @prefix_keys.empty?
      raise InvalidPathError.new("An index needs a field") if Paths.parse(@field_path).empty?
    end

    # What a change at `segments` affects: one entity, every entity (nil), or nothing.
    def affected_by(segments : Array(Pathological::PathSegment)) : String | Nil | Bool
      @prefix_keys.each_with_index do |key, i|
        return nil if i >= segments.size
        return false unless segments[i].as?(Pathological::KeySegment).try(&.key) == key
      end
      return nil if segments.size == @prefix_keys.size
      entity = segments[@prefix_keys.size].as?(Pathological::KeySegment) || return false
      "#{@prefix}.#{entity.key}"
    end

    def put(slot : Int32, entity_path : String, field_value : Value) : Nil
      @lock.write do
        partition = @partitions[slot] ||= Partition.new
        if old = partition.by_entity.delete(entity_path)
          if entities = partition.by_value[old]?
            entities.delete(entity_path)
            partition.by_value.delete(old) if entities.empty?
          end
        end
        next if field_value.nil?
        partition.by_entity[entity_path] = field_value
        (partition.by_value[field_value] ||= Set(String).new) << entity_path
      end
    end

    def clear(slot : Int32) : Nil
      @lock.write { @partitions.delete(slot) }
    end

    def candidates(slot : Int32, field_value : Value) : Array(String)
      @lock.read { @partitions[slot]?.try(&.by_value[field_value]?).try(&.to_a) || Array(String).new }
    end

    def size : Int64
      @lock.read { @partitions.sum(0_i64) { |_, partition| partition.by_entity.size } }
    end

    def to_value : Hash(String, Value)
      Hash(String, Value){"name" => @name, "prefix" => @prefix, "field_path" => @field_path, "entries" => size}
    end
  end

  class IndexManager
    @indexes = Hash(String, SecondaryIndex).new
    @has_indexes = Atomic(Bool).new(false)
    @lock = Sync::RWLock.new

    def empty? : Bool
      !@has_indexes.get(:relaxed)
    end

    def add(index : SecondaryIndex) : Nil
      @lock.write do
        raise ClientError.new("ERR", "Index '#{index.name}' already exists") if @indexes.has_key?(index.name)
        @indexes[index.name] = index
        @has_indexes.set(true, :relaxed)
      end
    end

    def drop(name : String) : Bool
      @lock.write do
        removed = !@indexes.delete(name).nil?
        @has_indexes.set(!@indexes.empty?, :relaxed)
        removed
      end
    end

    def get(name : String) : SecondaryIndex?
      @lock.read { @indexes[name]? }
    end

    def all : Array(SecondaryIndex)
      @lock.read { @indexes.values }
    end
  end
end
