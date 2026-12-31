require "./shard_undo"
require "./keep_order"

module Tremula
  # How to take back what was done to collections. Each step only has what has changed, however large the collection is.
  class Shard
    private class Undo
      # Items that were added at one end of a list.
      class PushStep < Step
        def initialize(@list : ListData, @items : Array(Node), @left : Bool)
          @there = true
        end

        def weight : Int32
          @items.size
        end

        def toggle : Nil
          if @there
            @items.size.times { @left ? @list.shift : @list.pop }
          else
            @items.each { |item| @left ? @list.unshift(item) : @list.push(item) }
          end
          @there = !@there
        end
      end

      # An item that was removed from anywhere in a list.
      class RemoveStep < Step
        def initialize(@list : ListData, @index : Int32, @item : Node)
          @there = false
        end

        def weight : Int32
          # All that comes after it has to move.
          1 + (@list.size - @index) // 512
        end

        def toggle : Nil
          @there ? @list.delete_at(@index) : @list.insert(@index, @item)
          @there = !@there
        end
      end

      # An item that has replaced another one.
      class ReplaceStep < Step
        def initialize(@list : ListData, @index : Int32, @other : Node)
        end

        def toggle : Nil
          @other, @list[@index] = @list[@index], @other
        end
      end

      # Members that were added to a set.
      class AddedStep < Step
        def initialize(@set : SetData, @members : Array(Value))
          @there = true
        end

        def weight : Int32
          @members.size
        end

        def toggle : Nil
          if @there
            hash = @set.@hash
            @members.reverse_each { |member| hash.tremula_take_last(member) }
          else
            @members.each { |member| @set.add(member) }
          end
          @there = !@there
        end
      end

      # A member of a set, and where it was.
      record Placed, place : Int32, member : Value

      # Members that were removed from a set.
      class RemovedStep < Step
        def initialize(@set : SetData, @members : Array(Placed))
          @there = false
        end

        def weight : Int32
          @members.size
        end

        def toggle : Nil
          hash = @set.@hash
          @members.each { |entry| @there ? hash.delete(entry.member) : hash.tremula_restore(entry.place, entry.member, nil) }
          @there = !@there
        end
      end

      # A consumer group that is new.
      class GroupStep < Step
        def initialize(@stream : Data::StreamData, @group : Data::ConsumerGroup)
          @there = true
        end

        def toggle : Nil
          @there ? @stream.groups.tremula_take_last(@group.name) : (@stream.groups[@group.name] = @group)
          @there = !@there
        end
      end

      # Entries that a consumer has got.
      class DeliveryStep < Step
        def initialize(@group : Data::ConsumerGroup, @entries : Array(Data::PendingEntry), @cursor : Data::StreamId)
          @there = true
        end

        def weight : Int32
          @entries.size
        end

        def toggle : Nil
          @cursor, @group.last_delivered_id = @group.last_delivered_id, @cursor
          if @there
            @entries.reverse_each { |entry| @group.pending.tremula_take_last(entry.id) }
          else
            @entries.each { |entry| @group.pending[entry.id] = entry }
          end
          @there = !@there
        end
      end

      # Entries that a consumer has acknowledged.
      class AcknowledgedStep < Step
        def initialize(@group : Data::ConsumerGroup, @entries : Array({Int32, Data::PendingEntry}))
          @there = false
        end

        def weight : Int32
          @entries.size
        end

        def toggle : Nil
          pending = @group.pending
          @entries.each { |place, entry| @there ? pending.delete(entry.id) : pending.tremula_restore(place, entry.id, entry) }
          @there = !@there
        end
      end

      class PendingStep < Step
        def initialize(@group : Data::ConsumerGroup, @other : Hash(Data::StreamId, Data::PendingEntry))
        end

        def toggle : Nil
          @other, @group.pending = @group.pending, @other
        end
      end

      class BloomStep < Step
        def initialize(@filter : Data::BloomFilterData, @change : Data::BloomFilterData::Change)
        end

        def weight : Int32
          @change.size
        end

        def toggle : Nil
          @filter.toggle(@change)
        end
      end

      class HyperLogLogStep < Step
        def initialize(@hll : Data::HyperLogLogData, @change : Data::HyperLogLogData::Change)
        end

        def weight : Int32
          @change.size
        end

        def toggle : Nil
          @hll.toggle(@change)
        end
      end

      # A byte of text or bytes that was changed in place.
      class ByteStep < Step
        def initialize(@place : Pointer(UInt8), @other : UInt8)
        end

        def toggle : Nil
          @other, @place.value = @place.value, @other
        end
      end

      # A map with two entries keeps them in their order, and a larger one doesn't. So one that has grown has to become
      # as small again.
      class GrownStep < Step
        @first : String
        @second : String

        def initialize(@map : MapData)
          @first, @second = @map.keys
          @small = false
        end

        def toggle : Nil
          @small ? @map.grow : @map.shrink(@first, @second)
          @small = !@small
        end
      end

      # Hashes with gaps to which something may have to go back.
      @gaps = Set(UInt64).new
      # Nodes whose content was made by this attempt, so nobody has to go back to it.
      @own = Set(UInt64).new

      def gaps?(hash : Hash) : Bool
        @gaps.includes?(hash.object_id)
      end

      # Has to be called before something is deleted from a hash.
      def leave_gaps(hash : Hash) : Nil
        # Nothing has to go back yet. There should be enough room for what comes next, or else each attempt might have to
        # copy all of it.
        hash.tremula_make_room if @gaps.add?(hash.object_id)
      end

      def own?(node : Node) : Bool
        @own.includes?(node.object_id)
      end

      def own(node : Node) : Nil
        @own << node.object_id
      end

      # Within an attempt that is part of another one, that one's content has to be there again if it fails.
      def disown : Nil
        @own.clear
      end
    end

    # Adds to a set. Returns what is new.
    private def add_members(node : Node?, set : SetData, members : Array(Value)) : Array(Value)
      undo = @undo
      if undo && node && undo.gaps?(set.@hash) && set.@hash.tremula_room < members.size && set.@hash.tremula_room < members.count { |member| !set.includes?(member) }
        # This would close the gaps, so the old one stays as it is. That happens as rarely as growing.
        copy = SetData.new(initial_capacity: (set.size + members.size) * 2)
        set.each { |member| copy.add(member) }
        add_step(undo, Undo::ContentStep.new(node, owned: false))
        node.value = set = copy
      end
      added = members.select { |member| set.@hash.tremula_add?(member, nil) }
      add_step(undo, Undo::AddedStep.new(set, added)) if undo && !added.empty?
      added
    end

    # Returns what was there.
    private def remove_members(set : SetData, members : Array(Value)) : Array(Value)
      undo = @undo || return members.select { |member| set.delete(member) }
      hash = set.@hash
      undo.leave_gaps(hash)
      removed = Array(Undo::Placed).new
      members.each do |member|
        place = hash.tremula_place?(member) || next
        # What has to go back is what was there: 1, even if the request says 1.0.
        removed << Undo::Placed.new(place, hash.tremula_key_at(place))
        hash.delete(member)
      end
      add_step(undo, Undo::RemovedStep.new(set, removed)) unless removed.empty?
      removed.map(&.member.as(Value))
    end

    # Returns how many weren't there, as far as a Bloom filter can tell.
    private def add_items(filter : Data::BloomFilterData, items : Array(Value)) : Int64
      undo = @undo || return items.count { |item| filter.add(item) }.to_i64
      change = Data::BloomFilterData::Change.new(filter.filter)
      added = filter.add(items, change)
      add_step(undo, Undo::BloomStep.new(filter, change)) if added > 0
      added
    end

    private def add_items(node : Node?, hll : Data::HyperLogLogData, items : Array(Value)) : Bool
      undo = @undo
      if undo.nil? || node.nil? || undo.own?(node) || hll.may_convert?(items.size)
        hll = writable_copy(node, hll)
        return items.count { |item| hll.add(item) } > 0
      end
      change = Data::HyperLogLogData::Change.new
      return false unless hll.add(items, change)
      add_step(undo, Undo::HyperLogLogStep.new(hll, change))
      true
    end

    private def create_group(stream : Data::StreamData, name : String, start_from : String) : Nil
      group = stream.create_group(name, start_from)
      @undo.try { |undo| add_step(undo, Undo::GroupStep.new(stream, group)) }
    end

    private def deliver(stream : Data::StreamData, name : String, consumer : String, count : Int32, now : Time) : Array(Data::StreamEntry)
      undo = @undo || return stream.read_group(name, consumer, count, now)
      group = stream.group(name)
      pending, cursor = group.pending, group.last_delivered_id
      if undo.gaps?(pending) && pending.tremula_room < count && pending.tremula_room < (more = stream.after(cursor, count).size)
        copy = Hash(Data::StreamId, Data::PendingEntry).new(initial_capacity: (pending.size + more) * 2)
        pending.each { |id, entry| copy[id] = entry }
        add_step(undo, Undo::PendingStep.new(group, pending))
        group.pending = copy
      end
      entries = stream.read_group(name, consumer, count, now)
      add_step(undo, Undo::DeliveryStep.new(group, entries.map { |entry| group.pending[entry.id] }, cursor)) unless entries.empty?
      entries
    end

    private def acknowledge(stream : Data::StreamData, name : String, ids : Array(Data::StreamId)) : Int64
      undo = @undo || return stream.ack(name, ids)
      pending = stream.group(name).pending
      undo.leave_gaps(pending)
      acknowledged = Array({Int32, Data::PendingEntry}).new
      ids.each do |id|
        place = pending.tremula_place?(id) || next
        acknowledged << {place, pending.delete(id).not_nil!}
      end
      add_step(undo, Undo::AcknowledgedStep.new(stream.group(name), acknowledged)) unless acknowledged.empty?
      acknowledged.size.to_i64
    end

    # Runs a change that can't be taken back in parts, with a copy if there has to be one. That is so at most once for each
    # collection and attempt.
    private def writable_copy(node : Node?, content : Data::HyperLogLogData) : Data::HyperLogLogData
      undo = @undo
      return content if undo.nil? || node.nil? || undo.own?(node)
      add_step(undo, Undo::ContentStep.new(node, owned: false))
      copy = content.dup
      node.value = copy
      undo.own(node)
      copy
    end

    # Replaces what can be a lot more than the request has. Keeps the former only if somebody may have to go back to it.
    private def replace_large(node : Node, bytes : Bytes) : Nil
      if undo = @undo
        if undo.own?(node)
          node.value.as?(SlabHandle).try { |handle| @slab.free(handle) }
          node.value = @slab.alloc(bytes)
          return recount(node)
        end
        undo.own(node)
      end
      replace_value(node, bytes)
    end

    # Replaces what is at `segments`, like `set`.
    def put_large(segments : Path, bytes : Bytes, owner_key : String? = nil, now : Time = Time.utc) : Nil
      synchronize do
        undo = @undo
        if undo && trace(segments, now) && undo.own?(@trail.last) && @trail.last.value.is_a?(SlabHandle)
          node = @trail.last
          replace_large(node, bytes)
          node.expires_at = nil
          node.idle_ttl_ms = nil
          commit
          return track_access(owner_key, now)
        end
        set(segments, bytes, owner_key: owner_key, now: now)
        undo.try { |attempt| stored_node(segments).try { |node| attempt.own(node) } }
      end
    end
  end
end
