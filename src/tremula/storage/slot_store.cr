require "log"
require "./object_storage"
require "../cluster/slot_log"
require "tremula/wire/codec"

module Tremula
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
          return unless parts.size == 4 && parts.none?(Nil)
          slot, term, seq, base = parts.compact
          new(name, slot.to_i32, term, seq, base)
        end
      end

      # The data of a slot: a dump of the state at `seq`, or nil if there is none, and the
      # entries after that. What comes after `certain` was only stored in an earlier term than the
      # latest one, whose primary may have had something else there. It has to be stored again
      # by whoever goes on with it, or else that could still turn up.
      #
      # When recovered from CBOR snapshots, `raw_state` holds the raw CBOR slice of `state`
      # so `Slot#load_cbor` can stream directly into off-heap slabs without building an
      # intermediate `Value` tree; `#state` decodes it lazily for callers that need `Value`.
      class Recovered
        getter seq : Int64
        getter term : Int64
        getter entries : Array(Cluster::Entry)
        getter certain : Int64
        getter raw_state : Bytes?
        @state : Value
        @state_decoded : Bool

        def initialize(@state : Value, @seq : Int64, @term : Int64, @entries : Array(Cluster::Entry), @certain : Int64, @raw_state : Bytes? = nil)
          @state_decoded = @raw_state.nil?
        end

        def state : Value
          unless @state_decoded
            @state = @raw_state.try { |raw| Wire::Codec.decode_value(raw) }
            @state_decoded = true
          end
          @state
        end

        def has_state? : Bool
          !@raw_state.nil? || !@state.nil?
        end
      end

      def initialize(@storage : ObjectStorage)
      end

      # --- Writing ---

      # Writes the segment with the given number. Returns false if there is one already, which
      # means that another node has fenced this one off.
      def write_segment(node : String, number : Int64, sections : Array(Section)) : Bool
        name = segment_name(node, number)
        segment = encode_segment(sections, fence: false)
        # After an attempt whose reply was lost, it is there already.
        create_segment(name, segment) || @storage.get?(name) == segment.to_slice + Envelope::SIZE
      end

      # What comes first can be read without the rest.
      private def create_segment(name : String, segment : IO::Memory) : Bool
        @storage.create(name, segment, head: SlotStore.head_size(segment.to_slice + Envelope::SIZE))
      end

      protected def self.head_size(bytes : Bytes) : Int32
        IO::ByteFormat::BigEndian.decode(UInt32, bytes[0, 4]).to_i32 + 4
      end

      private def encode_segment(sections : Array(Section), fence : Bool, statement : Value = nil) : IO::Memory
        header = sections.map do |section|
          ([section.slot.to_i64, section.term, section.base, section.first, section.last] of Value).as(Value)
        end
        head = Wire::Codec.encode_value(([header, fence, statement] of Value).as(Value))

        io = Envelope.buffer(1024 + sections.sum { |section| 64 + section.entries.sum(&.bytes) })
        io.write_bytes(head.size.to_u32, IO::ByteFormat::BigEndian)
        io.write(head)
        Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, sections.size.to_u64)
        sections.each do |section|
          Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, section.entries.size.to_u64)
          section.entries.each do |entry|
            if id = entry.id
              Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, 4_u64)
              Wire::Codec.encode_value(entry.term, io)
              Wire::Codec.encode_value(entry.time, io)
              Wire::Codec.encode_value(entry.payload, io)
              Wire::Codec.encode_value(id.to_value, io)
            else
              Wire::Codec.write_head(io, Wire::Codec::MAJOR_ARRAY, 3_u64)
              Wire::Codec.encode_value(entry.term, io)
              Wire::Codec.encode_value(entry.time, io)
              Wire::Codec.encode_value(entry.payload, io)
            end
          end
        end
        io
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
        segment = encode_segment(Array(Section).new, fence: false, statement: statement)
        create_segment(name, segment) || @storage.get?(name) == segment.to_slice + Envelope::SIZE
      end

      # The most that is put in one object. All of it is in memory several times while that is made, and
      # large buffers make the heap of the garbage collector grow for good.
      MAX_PACK_BYTES = 4 * 1024 * 1024
      PACK_PARALLEL  = 4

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
          mutex = Sync::Mutex.new
          each_parallel(some) do |name|
            bytes = begin
              @storage.get?(name)
            rescue ex : DamagedError
              # It stays as it is.
              Log.error { ex.message }
              nil
            end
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
        create_segment("#{PACKS}#{node}/#{names.first.rpartition('/')[2]}-#{names.last.rpartition('/')[2]}", encode_segment(merge(sections), fence: false))
        # Whoever doesn't find these any more finds the pack.
        @storage.delete(names)
      end

      # Joins sections that continue each other.
      private def merge(sections : Array(Section)) : Array(Section)
        runs = Array(Array(Section)).new
        # Where the latest sections of each slot are.
        latest = Hash(Int32, Array(Section)).new
        sections.each do |section|
          run = latest[section.slot]?
          before = run.try(&.last)
          if run && before && before.term == section.term && before.base == section.base && section.first == before.last + 1
            run << section
          else
            runs << (latest[section.slot] = [section])
          end
        end
        runs.map do |run|
          first = run.first
          next first if run.size == 1
          # As large as necessary from the start, because this can be megabytes.
          entries = Array(Cluster::Entry).new(run.sum(&.entries.size))
          run.each { |section| entries.concat(section.entries) }
          Section.new(first.slot, first.term, first.base, first.first, entries)
        end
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
          bytes = begin
            @storage.get?(segment_name(node, number))
          rescue ex : DamagedError
            Log.warn { "Ignoring damaged withdrawal segment for #{node}: #{ex.message}" }
            return
          end || return
          begin
            sections, fence, statement = Wire::Codec.decode_value(bytes[4...SlotStore.head_size(bytes)]).as(Array(Value))
          rescue ex : Wire::DecodeError
            Log.warn { "Ignoring unreadable withdrawal segment for #{node}: #{ex.message}" }
            return
          end
          return statement if statement
          return unless fence == true && sections.as(Array(Value)).empty?
          number -= 1
        end
      end

      # Takes the next number of a node, so that a segment which it is just writing either is
      # there already or fails. Nothing is confirmed by the object store after this that
      # `recover` wouldn't find.
      def fence(node : String) : Nil
        segment = encode_segment(Array(Section).new, fence: true)
        until create_segment(segment_name(node, last_segment(node) + 1), segment)
        end
      end

      # With `repair`, one that exists already is checked, and written again if it is damaged.
      # `size` is how large it will probably be. Returns how large it was.
      def write_snapshot(slot : Int32, term : Int64, seq : Int64, base : Int64, last_term : Int64, state : Value, repair : Bool = false, size : Int = 1024) : Int32
        snapshot = Envelope.buffer(size)
        Wire::Codec.encode_value([last_term, state] of Value, snapshot)
        write_snapshot_buffer(slot, term, seq, base, snapshot, repair)
      end

      # Writes a pre-encoded `[last_term, state]` snapshot envelope buffer directly to storage.
      def write_snapshot_buffer(slot : Int32, term : Int64, seq : Int64, base : Int64, snapshot : IO::Memory, repair : Bool = false) : Int32
        name = Snapshot.name(slot, term, seq, base)
        # It may exist from an attempt that seemed to fail, and has the same content then.
        unless @storage.create(name, snapshot) || !repair
          replace_damaged(name, snapshot)
        end
        snapshot.size
      end

      private def replace_damaged(name : String, snapshot : IO::Memory) : Nil
        @storage.get?(name)
      rescue ex : DamagedError
        Log.warn { "Replacing #{name}: #{ex.message}" }
        @storage.replace(name, snapshot)
      end

      # Everything that has writes since the snapshots.
      def write_names : Set(String)
        @storage.list(SEGMENTS).concat(@storage.list(PACKS)).to_set
      end

      # What a segment has, and where that begins.
      protected def self.decode_segment(bytes : Bytes) : {Array(SectionHeader), Int32}
        size = head_size(bytes)
        head = Wire::Codec.decode_value(bytes[4...size]).as(Array(Value))
        Format.limit!("A segment in the object store", head.size, 3)
        headers = head[0].as(Array(Value)).map do |item|
          Format.limit!("A segment in the object store", item.as(Array(Value)).size, 5)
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
        # The slots of which something is damaged, and what.
        getter damaged = Hash(Int32, String).new
        getter bases = Hash(Int32, Hash(Int64, Int64)).new { |hash, slot| hash[slot] = Hash(Int64, Int64).new }
        # The first entry that the primary of each term stored.
        getter firsts = Hash(Int32, Hash(Int64, Int64)).new { |hash, slot| hash[slot] = Hash(Int64, Int64).new(Int64::MAX) }
        getter entries = Hash(Int32, StoredEntries).new { |hash, slot| hash[slot] = StoredEntries.new }

        def initialize(@slots : Set(Int32))
          @mutex = Sync::Mutex.new
        end

        def synchronize(& : -> T) : T forall T
          @mutex.synchronize { yield }
        end

        # Notes that a segment is damaged. `headers` is what it has, if at least that is known.
        def damaged(name : String, message : String, headers : Array(SectionHeader)?) : Nil
          synchronize do
            @names << name
            affected = headers ? headers.map(&.slot) : @slots
            affected.each { |slot| @damaged[slot] ||= message if @slots.includes?(slot) }
          end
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

      # Finds the latest confirmed state of the given slots. Those of which something is damaged are
      # missing in the result: it could lack confirmed writes, or be wrong.
      def recover(slots : Set(Int32)) : Hash(Int32, Recovered)
        result = Hash(Int32, Recovered).new
        recover(slots) { |slot, recovered| result[slot] = recovered }
        result
      end

      # Yields each slot as soon as it is there, one at a time and in no particular order, so that not
      # all of them have to be in memory at once.
      def recover(slots : Set(Int32), &block : Int32, Recovered -> Nil) : Nil
        found = Found.new(slots)
        remaining = slots.dup
        10.times do
          return try_recover(remaining, found, block)
        rescue Outdated
          # Something was replaced while this was reading it. What has been read doesn't have to be read
          # again, so this doesn't take as long the next time.
        end
        raise Error.new("The object store changes too quickly to recover from it")
      end

      # Removes those that it has yielded from `slots`.
      private def try_recover(slots : Set(Int32), found : Found, block : Int32, Recovered -> Nil) : Nil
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
        rescue ex : DamagedError
          headers = begin
            read_header(name)
          rescue DamagedError
            nil
          end
          found.damaged(name, ex.message.to_s, headers)
        end
        raise Outdated.new if missing.get

        turn = Sync::Mutex.new
        each_parallel(slots.to_a) do |slot|
          next if found.synchronize { found.damaged.has_key?(slot) }
          known, first, saved, entries = found.synchronize { {found.bases[slot], found.firsts[slot], snapshots[slot], found.entries[slot]} }
          recovered = assemble(slot, known, first, saved, entries)
          turn.synchronize do
            block.call(slot, recovered)
            slots.delete(slot)
          end
          found.synchronize { found.entries.delete(slot) }
        rescue ex : DamagedError
          found.synchronize { found.damaged[slot] = ex.message.to_s }
        end
        found.damaged.group_by(&.[1]).each do |message, list|
          Log.error { "Can't load slots #{list.map(&.[0]).sort!.join(", ")}: #{message}" }
        end
      end

      private def assemble(slot : Int32, bases : Hash(Int64, Int64), firsts : Hash(Int64, Int64), snapshots : Array(Snapshot), entries : StoredEntries) : Recovered
        valid = ->(term : Int64, seq : Int64) { bases.all? { |later, base| later <= term || seq <= base } }

        raw_state : Bytes? = nil
        seq = last_term = 0_i64
        if best = snapshots.select { |snapshot| valid.call(snapshot.term, snapshot.seq) }.max_by?(&.seq)
          bytes = @storage.get?(best.name) || raise Outdated.new
          reader = Wire::SliceReader.new(bytes)
          r = pointerof(reader)
          initial = r.value.read_byte
          size = Wire::Codec.read_length_from(r, initial & 0x1f_u8) if (initial >> 5) == Wire::Codec::MAJOR_ARRAY
          raise DamagedError.new("Invalid snapshot envelope in #{best.name}") unless size && size >= 2
          Format.limit!(best.name, size, 2)
          r.value.reserve(2)
          r.value.unreserve(1)
          last_term = Wire::Codec.read_value_from(r, Wire::Codec::MAX_DEPTH).as(Int64)
          r.value.unreserve(1)
          raw_state = Wire::Codec.skip_item_slice(r, Wire::Codec::MAX_DEPTH)
          Wire::Codec.reject_trailing_from!(reader)
          seq = best.seq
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
        Recovered.new(nil, seq, last_term, contiguous, doubtful ? doubtful.seq - 1 : seq + contiguous.size, raw_state: raw_state)
      end

      # --- Garbage collection ---

      @headers = Hash(String, Array(SectionHeader)).new
      @collecting = Sync::Mutex.new

      # Deletes what newer snapshots have replaced. A snapshot only counts if it is of the
      # current term of its slot, because then every later primary will know about it. The
      # block returns the terms, and has to look them up when it is called. The latest segment
      # of the nodes in `alive` stays, because its number still matters. If something is so damaged that
      # nobody knows what it was, it is only deleted if it is `covered` by the snapshots.
      def collect_garbage(alive : Enumerable(String), covered : Set(String) = Set(String).new, & : -> Array(Int64)) : Int32
        @collecting.synchronize { collect(alive, covered) { yield } }
      end

      private def collect(alive : Enumerable(String), covered : Set(String), & : -> Array(Int64)) : Int32
        snapshots = @storage.list(SNAPSHOTS).compact_map { |name| Snapshot.parse(name) }
        segments = @storage.list(SEGMENTS)
        names = segments + @storage.list(PACKS)
        names_set = names.to_set
        @headers.select! { |name, _| names_set.includes?(name) }
        mutex = Sync::Mutex.new
        unknown = names.reject { |name| @headers.has_key?(name) }
        unreadable = Array(String).new
        each_parallel(unknown) do |name|
          headers = read_header(name)
          mutex.synchronize { @headers[name] = headers } if headers
        rescue ex : DamagedError
          if covered.includes?(name)
            mutex.synchronize { unreadable << name }
          else
            # Nobody knows if it is still needed.
            Log.error { ex.message }
          end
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
        garbage.concat(unreadable.reject { |name| latest.includes?(name) })
        @storage.delete(garbage)
        garbage.size
      end

      private def read_header(name : String) : Array(SectionHeader)?
        @storage.head?(name, HEAD_BYTES).try { |head| SlotStore.decode_segment(head)[0] }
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
