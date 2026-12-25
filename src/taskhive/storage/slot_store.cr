require "log"
require "./object_storage"
require "../cluster/slot_log"
require "../wire/codec"

module TaskHive
  module Storage
    # Keeps the data of slots in the object store: snapshots of single slots, and segments
    # with the latest writes of all slots of a node.
    #
    # A primary that lost its slot without knowing may still add writes here that its
    # successor doesn't have. Therefore everything says which term it belongs to, and which
    # entry that term started after (its base): what was stored in an earlier term after the
    # base of a later one was never confirmed, and is ignored.
    #
    # What matters is who stored an entry last, not who wrote it. A primary can go on with
    # entries that the one before it lacked, and stores them again.
    class SlotStore
      Log = ::Log.for(self)

      SNAPSHOTS = "snap/"
      SEGMENTS  = "log/"
      # Enough for the header of nearly every segment.
      HEAD_BYTES = 32 * 1024
      # How many objects are read at the same time.
      PARALLEL = 16

      record Section, slot : Int32, term : Int64, base : Int64, first : Int64, entries : Array(Cluster::Entry) do
        def last : Int64
          @first + @entries.size - 1
        end
      end

      # What a segment has of one slot. `last` is `first - 1` if there are no entries.
      record SectionHeader, slot : Int32, term : Int64, base : Int64, first : Int64, last : Int64

      record Snapshot, name : String, slot : Int32, term : Int64, seq : Int64, base : Int64 do
        def self.name(slot : Int32, term : Int64, seq : Int64, base : Int64) : String
          "#{SNAPSHOTS}#{slot.to_s.rjust(6, '0')}/#{{term, seq, base}.join("-", &.to_s.rjust(16, '0'))}"
        end

        def self.parse(name : String) : Snapshot?
          parts = name.lchop(SNAPSHOTS).split(/[\/-]/).map(&.to_i64?)
          return nil unless parts.size == 4 && parts.none?(Nil)
          slot, term, seq, base = parts.compact
          new(name, slot.to_i32, term, seq, base)
        end
      end

      # The data of a slot: a dump of the state at `seq`, or nil if there is none, and the
      # entries after that. What comes after `certain` was only stored in an earlier term than the
      # latest one, whose primary may have had something else there. It has to be stored again
      # by whoever goes on with it, or else that could still turn up.
      record Recovered, state : Value, seq : Int64, term : Int64, entries : Array(Cluster::Entry), certain : Int64

      def initialize(@storage : ObjectStorage)
      end

      # --- Writing ---

      # Writes the segment with the given number. Returns false if there is one already, which
      # means that another node has fenced this one off.
      def write_segment(node : String, number : Int64, sections : Array(Section)) : Bool
        name = segment_name(node, number)
        bytes = encode_segment(sections, fence: false)
        # After an attempt whose reply was lost, it is there already.
        @storage.create(name, bytes) || @storage.get?(name) == bytes
      end

      private def encode_segment(sections : Array(Section), fence : Bool, statement : Value = nil) : Bytes
        header = sections.map do |section|
          ([section.slot.to_i64, section.term, section.base, section.first, section.last] of Value).as(Value)
        end
        head = Wire::Codec.encode_value(([header, fence, statement] of Value).as(Value))
        body = sections.map { |section| section.entries.map(&.to_value.as(Value)).as(Value) }

        io = IO::Memory.new
        io.write_bytes(head.size.to_u32, IO::ByteFormat::BigEndian)
        io.write(head)
        Wire::Codec.encode_value(body, io)
        io.to_slice
      end

      private def segment_name(node : String, number : Int64) : String
        "#{SEGMENTS}#{node}/#{number.to_s.rjust(12, '0')}"
      end

      # The number of the latest segment of a node, or 0. The garbage collection keeps it for
      # as long as the node is in the cluster.
      def last_segment(node : String) : Int64
        @storage.list("#{SEGMENTS}#{node}/").last?.try(&.rpartition('/').[2].to_i64) || 0_i64
      end

      # Writes a segment that says that the node has stopped, and that everything it has is
      # stored. Returns false if the node was fenced off before that.
      def write_withdrawal(node : String, number : Int64, statement : Value) : Bool
        name = segment_name(node, number)
        bytes = encode_segment(Array(Section).new, fence: false, statement: statement)
        @storage.create(name, bytes) || @storage.get?(name) == bytes
      end

      # What the node said when it stopped, if that is the last thing it has written.
      def withdrawal(node : String) : Value
        number = last_segment(node)
        # Those who have read it before this one may have fenced off the node.
        while number > 0
          bytes = @storage.get?(segment_name(node, number)) || return nil
          size = IO::ByteFormat::BigEndian.decode(UInt32, bytes[0, 4]).to_i32
          sections, fence, statement = Wire::Codec.decode_value(bytes[4, size]).as(Array(Value))
          return statement if statement
          return nil unless fence == true && sections.as(Array(Value)).empty?
          number -= 1
        end
      end

      # Takes the next number of a node, so that a segment which it is just writing either is
      # there already or fails. Nothing is confirmed by the object store after this that
      # `recover` wouldn't find.
      def fence(node : String) : Nil
        bytes = encode_segment(Array(Section).new, fence: true)
        until @storage.create(segment_name(node, last_segment(node) + 1), bytes)
        end
      end

      def write_snapshot(slot : Int32, term : Int64, seq : Int64, base : Int64, last_term : Int64, state : Value) : Nil
        # It may exist from an attempt that seemed to fail, and has the same content then.
        @storage.create(Snapshot.name(slot, term, seq, base), Wire::Codec.encode_value([last_term, state] of Value))
      end

      protected def self.decode_header(bytes : Bytes) : {Array(SectionHeader), Int32}?
        return nil if bytes.size < 4
        size = IO::ByteFormat::BigEndian.decode(UInt32, bytes[0, 4]).to_i32 + 4
        return nil if bytes.size < size
        raw = Wire::Codec.decode_value(bytes[4...size]).as(Array(Value))[0]
        headers = raw.as(Array(Value)).map do |item|
          slot, term, base, first, last = item.as(Array(Value)).map(&.as(Int64))
          SectionHeader.new(slot.to_i32, term, base, first, last)
        end
        {headers, size}
      end

      # --- Recovery ---

      private class Outdated < Error
      end

      # Finds the latest confirmed state of the given slots.
      def recover(slots : Set(Int32)) : Hash(Int32, Recovered)
        5.times do
          return try_recover(slots)
        rescue Outdated
          # Something was replaced by a newer snapshot while this was reading it.
        end
        raise Error.new("The object store changes too quickly to recover from it")
      end

      # What was stored in each term, by sequence number.
      private alias StoredEntries = Hash(Int64, Hash(Int64, Cluster::Entry))

      private def try_recover(slots : Set(Int32)) : Hash(Int32, Recovered)
        # In this order, whatever is missing from the segments is in a snapshot that is seen.
        segment_names = @storage.list(SEGMENTS)
        snapshots = Hash(Int32, Array(Snapshot)).new { |hash, slot| hash[slot] = Array(Snapshot).new }
        @storage.list(SNAPSHOTS).each do |name|
          snapshot = Snapshot.parse(name) || next
          snapshots[snapshot.slot] << snapshot if slots.includes?(snapshot.slot)
        end

        bases = Hash(Int32, Hash(Int64, Int64)).new { |hash, slot| hash[slot] = Hash(Int64, Int64).new }
        # The first entry that the primary of each term stored.
        firsts = Hash(Int32, Hash(Int64, Int64)).new { |hash, slot| hash[slot] = Hash(Int64, Int64).new(Int64::MAX) }
        snapshots.each { |slot, list| list.each { |snapshot| bases[slot][snapshot.term] = snapshot.base } }
        entries = Hash(Int32, StoredEntries).new { |hash, slot| hash[slot] = StoredEntries.new }

        mutex = Mutex.new
        each_parallel(segment_names) do |name|
          bytes = @storage.get?(name) || raise Outdated.new
          headers, size = SlotStore.decode_segment(bytes)
          next unless headers.any? { |header| slots.includes?(header.slot) }
          bodies = Wire::Codec.decode_value(bytes[size..]).as(Array(Value))
          mutex.synchronize do
            headers.each_with_index do |header, i|
              next unless slots.includes?(header.slot)
              bases[header.slot][header.term] = header.base
              firsts[header.slot][header.term] = Math.min(firsts[header.slot][header.term], header.first)
              stored = entries[header.slot][header.term] ||= Hash(Int64, Cluster::Entry).new
              bodies[i].as(Array(Value)).each_with_index do |raw, offset|
                entry = Cluster::Entry.from_value(header.first + offset, raw)
                stored[entry.seq] = entry
              end
            end
          end
        end

        result = Hash(Int32, Recovered).new
        each_parallel(slots.to_a) do |slot|
          known, first, saved, found = mutex.synchronize { {bases[slot], firsts[slot], snapshots[slot], entries[slot]} }
          recovered = assemble(slot, known, first, saved, found)
          mutex.synchronize { result[slot] = recovered }
        end
        result
      end

      protected def self.decode_segment(bytes : Bytes) : {Array(SectionHeader), Int32}
        decode_header(bytes) || raise Error.new("A log segment is truncated")
      end

      private def assemble(slot : Int32, bases : Hash(Int64, Int64), firsts : Hash(Int64, Int64), snapshots : Array(Snapshot), entries : StoredEntries) : Recovered
        valid = ->(term : Int64, seq : Int64) { bases.all? { |later, base| later <= term || seq <= base } }

        state : Value = nil
        seq = last_term = 0_i64
        if best = snapshots.select { |snapshot| valid.call(snapshot.term, snapshot.seq) }.max_by?(&.seq)
          bytes = @storage.get?(best.name) || raise Outdated.new
          term, state = Wire::Codec.decode_value(bytes).as(Array(Value))
          seq = best.seq
          last_term = term.as(Int64)
        end

        chosen = Hash(Int64, Cluster::Entry).new
        entries.keys.sort!.reverse_each do |stored_in|
          entries[stored_in].values.sort_by!(&.seq).each do |entry|
            next if entry.seq <= seq
            later = chosen[entry.seq]?
            # From where a later primary had something else, it has nothing in common with this one.
            break if !valid.call(stored_in, entry.seq) || (later && later.term != entry.term)
            chosen[entry.seq] = entry
          end
        end
        usable = chosen.values.sort_by!(&.seq)
        contiguous = usable.each_with_index.take_while { |entry, i| entry.seq == seq + 1 + i }.map(&.[0]).to_a
        if contiguous.size < usable.size
          Log.error { "Slot #{slot} has a gap after entry #{seq + contiguous.size}: ignoring #{usable.size - contiguous.size} later entries" }
        end
        latest = bases.keys.max?
        doubtful = contiguous.find { |entry| latest && entry.seq >= firsts[latest] && !entries[latest]?.try(&.has_key?(entry.seq)) }
        Recovered.new(state, seq, last_term, contiguous, doubtful ? doubtful.seq - 1 : seq + contiguous.size)
      end

      # --- Garbage collection ---

      @headers = Hash(String, Array(SectionHeader)).new

      # Deletes what newer snapshots have replaced. A snapshot only counts if it is of the
      # current term of its slot, because then every later primary will know about it. The
      # block returns the terms, and has to look them up when it is called. The latest segment
      # of the nodes in `alive` stays, because its number still matters.
      def collect_garbage(alive : Enumerable(String), & : -> Array(Int64)) : Int32
        snapshots = @storage.list(SNAPSHOTS).compact_map { |name| Snapshot.parse(name) }
        names = @storage.list(SEGMENTS)
        names_set = names.to_set
        @headers.select! { |name, _| names_set.includes?(name) }
        mutex = Mutex.new
        unknown = names.reject { |name| @headers.has_key?(name) }
        each_parallel(unknown) do |name|
          headers = read_header(name)
          mutex.synchronize { @headers[name] = headers } if headers
        end

        terms = yield
        newest = Hash(Int32, Snapshot).new
        snapshots.each do |snapshot|
          next unless snapshot.term == terms[snapshot.slot]?
          best = newest[snapshot.slot]?
          newest[snapshot.slot] = snapshot if best.nil? || snapshot.seq > best.seq
        end

        garbage = snapshots.select do |snapshot|
          best = newest[snapshot.slot]?
          best && (snapshot.term < best.term || (snapshot.term == best.term && snapshot.seq < best.seq))
        end.map(&.name)
        latest = names.group_by { |name| name.lchop(SEGMENTS).rpartition('/')[0] }.compact_map { |node, all| all.last if alive.includes?(node) }.to_set
        @headers.each do |name, headers|
          replaced = headers.all? do |header|
            best = newest[header.slot]?
            best && (header.term < best.term || (header.term == best.term && header.last <= best.seq))
          end
          garbage << name if replaced && !latest.includes?(name)
        end
        @storage.delete(garbage)
        garbage.size
      end

      private def read_header(name : String) : Array(SectionHeader)?
        head = @storage.head?(name, HEAD_BYTES) || return nil
        if decoded = SlotStore.decode_header(head)
          return decoded[0]
        end
        bytes = @storage.get?(name) || return nil
        SlotStore.decode_segment(bytes)[0]
      end

      # Runs the block for several items at a time. Raises the first error.
      private def each_parallel(items : Array(T), &block : T -> Nil) : Nil forall T
        return if items.empty?
        work = Channel(T).new(items.size)
        items.each { |item| work.send(item) }
        work.close
        workers = Math.min(PARALLEL, items.size)
        done = Channel(Exception?).new(workers)
        workers.times do
          spawn do
            failure : Exception? = nil
            while failure.nil? && (item = work.receive?)
              begin
                block.call(item)
              rescue ex
                failure = ex
              end
            end
            done.send(failure)
          end
        end
        failure : Exception? = nil
        workers.times { failure = done.receive || failure }
        raise failure if failure
      end
    end
  end
end
