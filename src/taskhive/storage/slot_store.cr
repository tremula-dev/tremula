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
      # Many small segments of a node in one object.
      PACKS = "pack/"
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

      # The most that is put in one object.
      MAX_PACK_BYTES = 16 * 1024 * 1024
      PACK_PARALLEL  = 8

      # Puts the segments of a node after the given number together, so that there aren't too many
      # objects to read for whoever loads its slots. The latest one has to stay, because its number
      # matters, and so does what says that a node has stopped, or was fenced off. Returns the number of
      # the last one that it has looked at.
      def pack(node : String, after : Int64) : Int64
        names = @storage.list("#{SEGMENTS}#{node}/")[0...-1]? || return after
        names.select! { |name| number_of(name) > after }
        packed = Array(String).new
        sections = Array(Section).new
        size = 0
        names.each_slice(PACK_PARALLEL) do |some|
          loaded = Hash(String, Bytes?).new
          mutex = Mutex.new
          each_parallel(some) do |name|
            bytes = @storage.get?(name)
            mutex.synchronize { loaded[name] = bytes }
          end
          some.each do |name|
            # It may have been collected.
            bytes = loaded[name] || next
            found = SlotStore.decode_sections(bytes)
            next if found.empty?
            if size + bytes.size > MAX_PACK_BYTES
              write_pack(node, packed, sections)
              packed.clear
              sections.clear
              size = 0
            end
            size += bytes.size
            packed << name
            sections.concat(found)
          end
        end
        write_pack(node, packed, sections)
        names.last?.try { |name| number_of(name) } || after
      end

      private def write_pack(node : String, names : Array(String), sections : Array(Section)) : Nil
        return if names.size < 2
        # If it exists, this was interrupted the last time, and it has at least the same.
        @storage.create("#{PACKS}#{node}/#{names.first.rpartition('/')[2]}-#{names.last.rpartition('/')[2]}", encode_segment(merge(sections), fence: false))
        # Whoever doesn't find these any more finds the pack.
        @storage.delete(names)
      end

      # Joins sections that continue each other.
      private def merge(sections : Array(Section)) : Array(Section)
        merged = Array(Section).new
        # Where the latest section of each slot is.
        latest = Hash(Int32, Int32).new
        sections.each do |section|
          before = latest[section.slot]?.try { |index| merged[index] }
          if before && before.term == section.term && before.base == section.base && section.first == before.last + 1
            before.entries.concat(section.entries)
          else
            latest[section.slot] = merged.size
            merged << section
          end
        end
        merged
      end

      private def number_of(name : String) : Int64
        name.rpartition('/')[2].to_i64
      end

      # The sections of a segment, or only those of the given slots.
      protected def self.decode_sections(bytes : Bytes, slots : Set(Int32)? = nil) : Array(Section)
        headers, size = decode_segment(bytes)
        return Array(Section).new if headers.empty? || (slots && headers.none? { |header| slots.includes?(header.slot) })
        bodies = Wire::Codec.decode_value(bytes[size..]).as(Array(Value))
        headers.zip(bodies).compact_map do |header, body|
          next if slots && !slots.includes?(header.slot)
          entries = body.as(Array(Value)).map_with_index { |raw, offset| Cluster::Entry.from_value(header.first + offset, raw) }
          Section.new(header.slot, header.term, header.base, header.first, entries)
        end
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

      # What was stored in each term, by sequence number.
      private alias StoredEntries = Hash(Int64, Hash(Int64, Cluster::Entry))

      # What the segments have of some slots.
      private class Found
        # The segments that have been read.
        getter names = Set(String).new
        getter bases = Hash(Int32, Hash(Int64, Int64)).new { |hash, slot| hash[slot] = Hash(Int64, Int64).new }
        # The first entry that the primary of each term stored.
        getter firsts = Hash(Int32, Hash(Int64, Int64)).new { |hash, slot| hash[slot] = Hash(Int64, Int64).new(Int64::MAX) }
        getter entries = Hash(Int32, StoredEntries).new { |hash, slot| hash[slot] = StoredEntries.new }

        def initialize(@slots : Set(Int32))
          @mutex = Mutex.new
        end

        def synchronize(& : -> T) : T forall T
          @mutex.synchronize { yield }
        end

        def add(name : String, sections : Array(Section)) : Nil
          synchronize do
            @names << name
            sections.each do |section|
              next unless @slots.includes?(section.slot)
              bases[section.slot][section.term] = section.base
              firsts[section.slot][section.term] = Math.min(firsts[section.slot][section.term], section.first)
              stored = entries[section.slot][section.term] ||= Hash(Int64, Cluster::Entry).new
              section.entries.each { |entry| stored[entry.seq] = entry }
            end
          end
        end
      end

      # Finds the latest confirmed state of the given slots.
      def recover(slots : Set(Int32)) : Hash(Int32, Recovered)
        found = Found.new(slots)
        10.times do
          return try_recover(slots, found)
        rescue Outdated
          # Something was replaced while this was reading it. What has been read doesn't have to be read
          # again, so this doesn't take as long the next time.
        end
        raise Error.new("The object store changes too quickly to recover from it")
      end

      private def try_recover(slots : Set(Int32), found : Found) : Hash(Int32, Recovered)
        # In this order, whatever is missing from the segments is in a pack or a snapshot that is seen.
        segment_names = @storage.list(SEGMENTS)
        segment_names.concat(@storage.list(PACKS))
        snapshots = Hash(Int32, Array(Snapshot)).new { |hash, slot| hash[slot] = Array(Snapshot).new }
        @storage.list(SNAPSHOTS).each do |name|
          snapshot = Snapshot.parse(name) || next
          snapshots[snapshot.slot] << snapshot if slots.includes?(snapshot.slot)
        end
        snapshots.each { |slot, list| list.each { |snapshot| found.bases[slot][snapshot.term] = snapshot.base } }

        missing = Atomic(Bool).new(false)
        each_parallel(segment_names.reject { |name| found.names.includes?(name) }) do |name|
          if bytes = @storage.get?(name)
            found.add(name, SlotStore.decode_sections(bytes, slots))
          else
            missing.set(true)
          end
        end
        raise Outdated.new if missing.get

        result = Hash(Int32, Recovered).new
        each_parallel(slots.to_a) do |slot|
          known, first, saved, entries = found.synchronize { {found.bases[slot], found.firsts[slot], snapshots[slot], found.entries[slot]} }
          recovered = assemble(slot, known, first, saved, entries)
          found.synchronize { result[slot] = recovered }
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
        segments = @storage.list(SEGMENTS)
        names = segments + @storage.list(PACKS)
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
        latest = segments.group_by { |name| name.lchop(SEGMENTS).rpartition('/')[0] }.compact_map { |node, all| all.last if alive.includes?(node) }.to_set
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
