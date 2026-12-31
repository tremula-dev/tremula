require "./manifest"

module Tremula
  module Cluster
    # Decides who should hold which slot. These are pure functions on a manifest, that
    # each node applies to the slots it is the primary of, a few at a time.
    module Planner
      # What the primary of a slot knows about a replica of it.
      record Copy, slot : Int32, node : String

      # How many slots and primaries each node has. Nodes that are leaving or suspended are
      # not candidates for more, and neither are those that lack a plugin, unless all do.
      #
      # A slot has one copy too many while a copy moves. All nodes agree on which one goes, and
      # it doesn't count any more. Otherwise, more would be moved than needed until it's gone.
      private class Load
        getter copies = Hash(String, Int32).new(0)
        getter primaries = Hash(String, Int32).new(0)
        getter learners = Hash(String, Int32).new(0)
        getter available : Array(String)
        @surplus : Array(String?)
        # Whether no copy moves.
        @calm : Bool
        # How many copies each node should have at most.
        @share : Int32

        def initialize(manifest : Manifest, unreachable = Set(String).new)
          @available = manifest.nodes.values.reject { |node| node.leaving || node.suspended || unreachable.includes?(node.id) }.map(&.id).sort!
          equipped = @available.select { |id| manifest.ready?(id) }
          @available = equipped unless equipped.empty?
          manifest.slots.each do |slot|
            slot.primary.try do |id|
              @primaries[id] += 1
              @copies[id] += 1
            end
            slot.in_sync.each { |id| @copies[id] += 1 }
            slot.learners.each do |id|
              @copies[id] += 1
              @learners[id] += 1
            end
          end
          @calm = @available.all? { |id| @learners[id] == 0 }
          @surplus = Array(String?).new(manifest.slots.size, nil)
          wanted = Math.min(manifest.replication_factor, @available.size)
          @share = (manifest.slots.size * wanted + @available.size - 1) // Math.max(1, @available.size)
          manifest.slots.each_with_index do |slot, number|
            next if slot.holders.count { |id| available?(id) } <= wanted
            in_sync = slot.in_sync.select { |id| available?(id) }
            # The node that a backup stood in for has come back.
            backup = slot.backups.first? if in_sync.empty? && slot.learners.size > 1
            victim = backup || giver(slot.primary, in_sync) || next
            @surplus[number] = victim
            @copies[victim] -= 1
            @calm = false
          end
        end

        # Which of the nodes with a copy should give it away: the one with the most. The primary would
        # have to hand over first, so another node that also has clearly too many is preferred.
        def giver(primary : String?, others : Array(String)) : String?
          fullest = others.max_by? { |id| @copies[id] }
          return fullest unless primary && available?(primary)
          return primary if fullest.nil?
          tolerance = @copies[fullest] > @share + 1 ? MAX_LEARNERS : 0
          @copies[primary] - @copies[fullest] > tolerance ? primary : fullest
        end

        # Whether something should move between two nodes that have `counts` of it. Whoever has more
        # than its share gives to those with less first while anything moves, so that nodes that act
        # at the same time don't give away too much.
        def uneven?(counts : Hash(String, Int32), from : String, to : String) : Bool
          return false if counts[from] - counts[to] < 2
          share = (@available.sum { |id| counts[id] } + @available.size - 1) // @available.size
          @calm || (counts[from] > share && counts[to] < share) || @available.none? { |id| counts[id] > share }
        end

        # The copy of a slot that goes once the others have caught up.
        def surplus(slot : Int32) : String?
          @surplus[slot]
        end

        def available?(id : String) : Bool
          @available.includes?(id)
        end
      end

      # The most slots that one node catches up with at a time.
      MAX_LEARNERS = 16

      # Adjusts the replicas of the slots that `me` is the primary of. `ready` learners
      # become in-sync, `lagging` replicas become learners, missing replicas are added, and
      # copies move from nodes with many to nodes with few, by adding the new one before
      # the old one is dropped. `apart` are pairs of nodes that can't
      # reach each other. Returns whether anything changed.
      def self.adjust(manifest : Manifest, me : String, ready : Set(Copy), lagging : Set(Copy), apart = Set({String, String}).new) : Bool
        changed = false
        load = Load.new(manifest)
        manifest.slots.each_with_index do |slot, id|
          next unless slot.primary == me

          slot.learners.select { |node| ready.includes?(Copy.new(id, node)) }.each do |node|
            slot.learners.delete(node)
            slot.backups.delete(node)
            slot.in_sync << node
            load.learners[node] -= 1
            changed = true
          end
          slot.in_sync.select { |node| lagging.includes?(Copy.new(id, node)) }.each do |node|
            slot.in_sync.delete(node)
            slot.learners << node
            load.learners[node] += 1
            changed = true
          end

          changed = true if add_copy(slot, me, manifest, load, apart) || drop_copy(slot, me, load.surplus(id), manifest, load, apart)
          changed = true if manifest.replication_factor > 1 && update_backups(slot, load, me, apart)
        end
        changed
      end

      # Which copies that had caught up when `seen` was in effect still count in `draft`, which can
      # be based on a newer manifest. If a node was suspended or dropped in between, even if it is
      # back by now, writes have been confirmed without it.
      def self.still_ready(ready : Set(Copy), seen : Manifest, draft : Manifest) : Set(Copy)
        ready.select do |copy|
          before, now = seen.slots[copy.slot], draft.slots[copy.slot]
          before.term == now.term && before.held_since(copy.node) == now.held_since(copy.node) && seen.nodes[copy.node]? == draft.nodes[copy.node]?
        end.to_set
      end

      # The number of copies a slot should have, given how many nodes there are.
      private def self.wanted(manifest : Manifest, load : Load) : Int32
        Math.min(manifest.replication_factor, load.available.size)
      end

      private def self.add_copy(slot : Assignment, me : String, manifest : Manifest, load : Load, apart : Set({String, String})) : Bool
        holders = slot.holders
        good = holders.select { |id| load.available?(id) && !apart.includes?({me, id}) }
        candidates = load.available.reject do |id|
          holders.includes?(id) || apart.includes?({me, id}) || good.any? { |holder| apart.includes?({holder, id}) }
        end
        moving = good.size >= wanted(manifest, load)
        # A copy only moves to where it can stay, even if that node is busy with others for now.
        candidates.reject! { |id| busy?(load, id) } unless moving
        target = candidates.min_by? { |id| load.copies[id] } || return false

        if moving
          return false if busy?(load, target)
          # One copy more, if that lets the fullest holder drop its own.
          return false if good.size > manifest.replication_factor || good.empty? || !slot.learners.empty?
          fullest = load.giver(me, good - [me]) || return false
          return false unless load.uneven?(load.copies, fullest, target)
          load.copies[fullest] -= 1
        end
        slot.learners << target
        load.learners[target] += 1
        load.copies[target] += 1
        true
      end

      private def self.busy?(load : Load, id : String) : Bool
        load.learners[id] >= MAX_LEARNERS
      end

      private def self.drop_copy(slot : Assignment, me : String, surplus : String?, manifest : Manifest, load : Load, apart : Set({String, String})) : Bool
        solid = [me] + slot.in_sync
        good = solid.select { |id| load.available?(id) }
        wanted = wanted(manifest, load)
        return false if good.size < wanted
        victim = slot.in_sync.find { |id| !load.available?(id) } || slot.learners.find { |id| !load.available?(id) || apart.includes?({me, id}) }
        # A backup isn't needed if the node that it stood in for has come back.
        victim ||= slot.backups.first? unless slot.in_sync.empty?
        if victim.nil?
          return false if good.size <= wanted
          # The primary hands over first.
          return false if surplus == me
          victim = surplus || return false
        end
        slot.drop_replica(victim)
        load.copies[victim] -= 1 unless victim == surplus
        true
      end

      # Has a learner back up the writes of a slot that has no in-sync replica.
      private def self.update_backups(slot : Assignment, load : Load, primary : String? = nil, apart = Set({String, String}).new) : Bool
        if slot.in_sync.empty?
          return false if slot.backups.any? { |id| load.available?(id) }
          slot.backups << (slot.learners.find { |id| load.available?(id) && !(primary && apart.includes?({primary, id})) } || return false)
        else
          return false if slot.backups.empty?
          slot.backups.clear
        end
        true
      end

      # Takes over from nodes that don't respond. They stay in the cluster, and can catch up
      # if they come back soon.
      #
      # A slot goes to an in-sync replica, or else to its backup, but only that can tell if it
      # has what was confirmed already. `claims` are the slots for which the caller, `me`, does.
      #
      # If no such copy can be reached, the slot can only come from the object store, which may
      # lack the latest writes that were confirmed in memory. So it stays with the silent node,
      # unless that
      #
      # - has `stored` everything that it had, and stopped after that
      # - is `gone`, together with its memory. If there is a copy on another silent node, the
      #   slot goes there, because that has everything.
      # - is `idle`, and all confirmed writes of the slot are in the object store anyway: since
      #   some manifest, nothing else confirms them, and `idle` says that everything from before
      #   that is stored
      def self.suspend(
        manifest : Manifest, silent : Set(String), me : String, claims = Set(Int32).new,
        stored = Set(String).new, gone = Set(String).new, idle = Hash(String, Int64).new,
      ) : Bool
        changed = false
        silent.each do |id|
          node = manifest.nodes[id]? || next
          next if node.suspended
          changed = true
          manifest.nodes[id] = node.copy_with(suspended: true, since: manifest.epoch + 1)
        end
        load = Load.new(manifest)
        manifest.slots.each_with_index do |slot, number|
          if (old = slot.primary) && silent.includes?(old)
            safe = stored.includes?(old) || (slot.alone? && (idle[old]? || -1_i64) >= slot.alone_since)
            changed = true if replace(manifest, slot, old, silent, load, claims.includes?(number) ? me : nil, safe, gone)
          end
          primary = slot.primary
          # If nobody can take over, it stays known which copies have everything.
          next if primary.nil? || silent.includes?(primary)
          changed = true if demote(slot, silent)
          slot.backups.reject! { |id| silent.includes?(id) }
          changed = true if stand_in(manifest, slot, load)
        end
        changed = true if place(manifest)
        changed
      end

      # Lets the primary `me` go on without replicas that only it can't reach. They stay
      # learners, and others back up the slots.
      def self.detour(manifest : Manifest, me : String, unreachable : Set(String)) : Bool
        changed = false
        load = Load.new(manifest, unreachable)
        manifest.slots.each do |slot|
          next unless slot.primary == me
          next unless demote(slot, unreachable) || slot.backups.any? { |id| unreachable.includes?(id) }
          changed = true
          slot.backups.reject! { |id| unreachable.includes?(id) }
          stand_in(manifest, slot, load)
        end
        changed
      end

      # Makes learners of the in-sync replicas among `nodes`.
      private def self.demote(slot : Assignment, nodes : Set(String)) : Bool
        lagging = slot.in_sync.select { |id| nodes.includes?(id) }
        slot.in_sync.reject! { |id| nodes.includes?(id) }
        slot.learners.concat(lagging)
        !lagging.empty?
      end

      # Gives a slot without an in-sync replica a backup.
      private def self.stand_in(manifest : Manifest, slot : Assignment, load : Load) : Bool
        return false unless slot.in_sync.empty? && slot.backups.empty? && manifest.replication_factor > 1
        unless slot.learners.any? { |id| load.available?(id) }
          holders = slot.holders
          if target = load.available.reject { |id| holders.includes?(id) }.min_by? { |id| load.copies[id] }
            slot.learners << target
            load.copies[target] += 1
          end
        end
        update_backups(slot, load)
      end

      # Returns whether another node could take over.
      private def self.replace(manifest : Manifest, slot : Assignment, old : String, silent : Set(String), load : Load, claimant : String?, stored : Bool, gone : Set(String)) : Bool
        if heir = slot.in_sync.reject { |id| silent.includes?(id) }.min_by? { |id| load.primaries[id] }
          slot.promote(heir, keep_old: false)
          slot.learners << old
          load.primaries[heir] += 1
        elsif claimant && slot.backups.includes?(claimant)
          slot.reload(claimant)
          load.primaries[claimant] += 1
        elsif gone.includes?(old) && (heir = slot.in_sync.find { |id| !gone.includes?(id) })
          slot.promote(heir, keep_old: false)
          entrust(manifest, heir)
          load.primaries[heir] += 1
        elsif gone.includes?(old) && (heir = slot.backups.find { |id| !gone.includes?(id) })
          slot.reload(heir)
          entrust(manifest, heir)
          load.primaries[heir] += 1
        elsif stored || gone.includes?(old)
          # A backup may have some writes that the object store doesn't.
          heir = slot.backups.find { |id| load.available?(id) }
          slot.reload(heir)
          load.primaries[heir] += 1 if heir
        else
          return false
        end
        load.primaries[old] -= 1
        true
      end

      # Notes that a node that may be suspended has got a slot. Even if it had stopped before, it
      # may be the only one that has all of that slot, until it says so again.
      private def self.entrust(manifest : Manifest, id : String) : Nil
        node = manifest.nodes[id]
        manifest.nodes[id] = node.copy_with(since: manifest.epoch + 2) if node.suspended
      end

      # The slots that `me` should hand to an in-sync replica, at most `limit`.
      def self.handoffs(manifest : Manifest, me : String, limit : Int32) : Array(Copy)
        load = Load.new(manifest)
        leaving = !load.available?(me)
        result = Array(Copy).new
        manifest.slots.each_with_index do |slot, id|
          break if result.size == limit
          next unless slot.primary == me
          targets = slot.in_sync.select { |node| load.available?(node) }
          target = targets.min_by? { |node| load.primaries[node] } || next

          # A copy that is too many can't go while it is the primary.
          excess = load.surplus(id) == me && targets.size >= wanted(manifest, load)
          next unless leaving || excess || load.uneven?(load.primaries, me, target)

          load.primaries[me] -= 1
          load.primaries[target] += 1
          result << Copy.new(id, target)
        end
        result
      end

      # Removes dead nodes. Their slots go to an in-sync replica if one is left, or else
      # to any node, which has to load them from the object store.
      def self.bury(manifest : Manifest, dead : Set(String)) : Bool
        known = dead.select { |id| manifest.nodes.has_key?(id) }
        return false if known.empty?
        known.each { |id| manifest.nodes.delete(id) }
        load = Load.new(manifest)
        manifest.slots.each do |slot|
          known.each { |id| slot.drop_replica(id) }
          primary = slot.primary
          next unless primary && known.includes?(primary)
          backup = slot.backups.find { |id| load.available?(id) } || slot.backups.first?
          if heir = slot.in_sync.min_by? { |id| load.primaries[id] }
            slot.promote(heir, keep_old: false)
          else
            heir = backup
            slot.reload(heir)
          end
          next if heir.nil?
          load.primaries[heir] += 1
          entrust(manifest, heir)
        end
        place(manifest)
        true
      end

      # Gives slots without a primary to the nodes that have the fewest.
      def self.place(manifest : Manifest) : Bool
        return false if manifest.slots.none?(&.primary.nil?)
        load = Load.new(manifest)
        nodes = load.available.empty? ? manifest.nodes.keys : load.available
        return false if nodes.empty?
        manifest.slots.each do |slot|
          next if slot.primary
          target = nodes.min_by { |id| {load.primaries[id], load.copies[id]} }
          slot.reload(target)
          load.primaries[target] += 1
          load.copies[target] += 1
        end
        true
      end
    end
  end
end
