require "./node"
require "./lost_writes"

module TaskHive
  module Cluster
    # Writes that were on the disk of this node when it ended (`DiskLog`). They are put where
    # whoever loads the slots next finds them. Slots that went on without them get them like other
    # writes that were left behind.
    class Node
      # Whether writes can be kept on the disk. Nil if they aren't supposed to be.
      def journal_healthy? : Bool?
        @disk.try(&.healthy?)
      end

      # How much the journal takes on the disk.
      def journal_bytes : Int64
        @disk.try(&.bytes) || 0_i64
      end

      private def recover_journal(disk : DiskLog) : Nil
        leftovers = disk.leftovers
        disk.start(@id)
        unless leftovers.empty?
          count = leftovers.sum(&.entries.size)
          Log.info { "The journal has #{count} writes to #{leftovers.map(&.slot).uniq!.size} slots that may not be anywhere else" }
          persist("Saving what the journal has") { store_leftovers(leftovers, disk.former_nodes) }
          @lost_mutex.synchronize do
            leftovers.each do |leftover|
              @lost << LostWrites.new(leftover.slot, leftover.entries, leftover.confirmed) if leftover.slot < @slots.size
            end
          end
          signal(@lost_requests)
        end
        # Nobody else can have used the same directory in the meantime, so these are certainly over.
        # Nobody has to wait for them any longer.
        persist("Ending the leases of former runs") { disk.former_nodes.each { |id| @watch.bury(id) } }
      end

      # Copies the writes to the object store, for slots that nobody else has taken over yet. Until
      # someone does, that is as good as if it had been done at the time: a term has the same writes
      # everywhere, and if there is a later one, those that it lacks are ignored.
      private def store_leftovers(leftovers : Array(DiskLog::Leftover), former : Set(String)) : Nil
        manifest = @control.relist
        sections = leftovers.compact_map do |leftover|
          last = leftover.entries.last
          assignment = manifest.slots[leftover.slot]? || next
          next unless assignment.term == last.term && former.any? { |id| assignment.holds?(id) }
          base = leftover.bases[last.term]? || next
          Storage::SlotStore::Section.new(leftover.slot, last.term, base, leftover.entries.first.seq, leftover.entries)
        end
        size = 0_i64
        batch = Array(Storage::SlotStore::Section).new
        sections.each_with_index do |section, index|
          batch << section
          size += section.entries.sum(&.bytes)
          next if size < MAX_SEGMENT_BYTES && index < sections.size - 1
          # What is there already may be from an attempt that seemed to fail, with other writes.
          @flushing.synchronize do
            until write_next(@id) { |number| @store.write_segment(@id, number, batch) }
              @segments = @store.last_segment(@id)
            end
          end
          size = 0_i64
          batch = Array(Storage::SlotStore::Section).new
        end
      end

      private def write_journal(disk : DiskLog) : Nil
        disk.wait
        unless disk.sync?
          # Some more may come until then.
          pause(JOURNAL_DELAY)
          return disk.commit
        end
        # What comes up in the meantime waits for the next time, so many writes share one.
        disk.sync { |slot, copy, seq| @slots[slot].on_disk!(copy, seq) }
        @slots.each(&.disk_failed) unless disk.healthy?
      end

      # Only what nobody waits for is written this late: replicas do it before they confirm, and
      # primaries before they answer.
      JOURNAL_DELAY = 2.milliseconds

      # Has to be called before a client is told about writes. They come back with
      # this node then, even if its process ends right after that.
      def commit_journal : Nil
        @disk.try(&.commit)
      end

      # The same for requests, whose senders go on with another node if this one has just stopped.
      private def journaled : Nil
        commit_journal
      rescue IO::Error
        raise ClientError.new("TRYAGAIN", "This node has stopped. The write may have been applied.")
      end

      private def trim_journal(disk : DiskLog) : Nil
        return unless disk.repair { @slots.each(&.record_again(disk)) }
        @slots.each(&.mark(disk))
        disk.commit
        disk.trim do |slot, last|
          next @slots[slot].settled >= last if last
          # Only looked up now, because a copy may just have been dropped. Its writes are among the
          # lost ones before the journal knows that.
          @lost_mutex.synchronize { @lost.none? { |lost| lost.slot == slot } }
        end
      end
    end
  end
end
