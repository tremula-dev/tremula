require "sync"
require "digest/crc32"
require "digest/sha256"
require "file_utils"
require "log"
require "tremula/errors"
require "../storage/directory"
require "../storage/envelope"
require "./slot_log"

module Tremula
  module Cluster
    # Keeps on the local disk what the object store doesn't have yet, so that it is still there
    # when the process ends without warning. Copies in the memory of other nodes make up for a
    # node that fails, but not for all of them failing at once.
    #
    # Everything is appended to numbered files, which are deleted once all they have is safe
    # elsewhere. A node that finds files of its predecessor returns what is in there like any
    # other writes that were left behind (`LostWrites`).
    #
    # This isn't used to load slots, so it doesn't matter if some of it is outdated or missing.
    class DiskLog
      Log = ::Log.for(self)

      class Error < Tremula::Error
      end

      # How a file starts. The first format has no number there.
      FORMAT    = "tremula-journal"
      LOCK_NAME = "lock"
      # From this size on, a new file is started.
      FILE_BYTES = 16_i64 * 1024 * 1024
      # With this much waiting in memory, whoever adds more writes it to the disk.
      BUFFER_BYTES = 1024 * 1024
      # Larger records can only come from a damaged file.
      MAX_RECORD_BYTES = 1_u32 << 30

      private enum Kind : UInt8
        # A write of a slot.
        Entry
        # The slot has another copy from here on.
        Reset
        # Which entry a term of the slot started after.
        Base
        # Up to where the writes of the slot are in the object store, and confirmed.
        Mark
      end

      # The writes of one copy of a slot. A slot has another one each time its log starts over.
      private record Run, slot : Int32, copy : Int64

      # A file, and the last write that it has of each copy.
      private class Segment
        getter path : String
        getter runs = Hash(Run, Int64).new

        def initialize(@path : String)
        end
      end

      # What a former run of the node has left.
      record Leftover, slot : Int32, entries : Array(Entry), confirmed : Int64, bases : Hash(Int64, Int64)

      # The ids of nodes that wrote the files which were found.
      getter former_nodes = Set(String).new
      getter? sync : Bool
      # Whether everything can be written at the moment.
      getter? healthy = true

      @lock : File
      @file : File? = nil
      @segments = Array(Segment).new
      @number = 0_i64
      @size = 0_i64
      @node = ""
      # Guards what has been added. Taken with slots locked, so nothing waits for the disk here.
      @mutex = Sync::Mutex.new
      # Held while writing.
      @writing = Sync::Mutex.new
      # Held while waiting for the disk, and taken before `@writing`. New writes can go on meanwhile.
      @syncing = Sync::Mutex.new
      # What has been written, but may not be on the disk itself yet, and files that were replaced
      # before that.
      @unsynced = Hash(Run, Int64).new
      @replaced = Array(File).new
      @buffer = IO::Memory.new
      @spare = IO::Memory.new
      # What the buffer has of each copy.
      @fresh = Hash(Run, Int64).new
      @added = 0_i64
      @written = 0_i64
      @copies = Hash(Int32, Int64).new(0_i64)
      # The last term whose base is in the current file.
      @terms = Hash(Int32, Int64).new
      @marks = Hash(Int32, {Int64, Int64}).new
      @wake = Channel(Nil).new(1)
      @closed = false
      @removed = false

      # `cluster` is what the nodes of the cluster have in common. With `sync`, `sync` has to be
      # called for writes to be safe if the whole machine fails.
      # `format` is that of the cluster, and `formats` are those that this version knows (`Storage::Format`).
      def initialize(@directory : String, cluster : String, @sync : Bool = false, @format : Int32 = Storage::Format::OLDEST, @formats : Range(Int32, Int32) = Storage::Format::ALL)
        @cluster = Digest::SHA256.hexdigest("journal of #{cluster}")[0, 16]
        @lock = begin
          Storage.make_directory(@directory, 0o700)
          File.open(File.join(@directory, LOCK_NAME), "w", 0o600)
        rescue ex : IO::Error
          raise Error.new("Can't keep a journal in #{@directory}: #{ex.message}. Choose another directory with --journal, or do without one with --no-journal")
        end
        begin
          @lock.flock_exclusive(blocking: false)
        rescue IO::Error
          @lock.close
          raise Error.new("The journal in #{@directory} is used by another node")
        end
        begin
          # Mistakes should show before there is anything to lose.
          names.each { |name| check_header(name) }
        rescue ex
          @lock.close
          raise ex
        end
      end

      private def names : Array(String)
        Dir.children(@directory).select(&.matches?(/\A\d{12}\.log\z/)).sort!
      end

      # --- Writing ---

      # Starts a new file for the node `id`.
      def start(id : String) : Nil
        @writing.synchronize do
          @node = id
          open_file
        end
      end

      # Goes on as the node `id`. What was added before is still that of the former one.
      def rename(id : String) : Nil
        write_out
        @writing.synchronize do
          return if @closed
          @node = id
          begin
            open_file if @healthy
          rescue ex : IO::Error
            fail(ex)
          end
        end
      end

      # Uses another format from now on. That needs a new file, because a file has only one.
      def format=(format : Int32) : Nil
        return if format == @format
        write_out
        @writing.synchronize do
          @format = format
          return if @closed || @file.nil? || !@healthy
          begin
            open_file
          rescue ex : IO::Error
            fail(ex)
          end
        end
      end

      private def open_file : Nil
        previous = @file
        next_number = Math.max(@number, names.last?.try(&.to_i64(strict: false)) || 0_i64) + 1
        path = File.join(@directory, "#{next_number.to_s.rjust(12, '0')}.log")
        file = File.open(path, "w", 0o600)
        header = IO::Memory.new
        header << FORMAT
        header << '-' << @format if @format > 1
        header << ' ' << @cluster << ' ' << @node << '\n'
        begin
          file.sync = true
          file.write(header.to_slice)
          if @sync
            file.fsync
            sync_directory
          end
        rescue ex
          file.close rescue nil
          File.delete?(path) rescue nil
          raise ex
        end
        @number = next_number
        @mutex.synchronize do
          @file = file
          @size = header.size.to_i64
          @segments << Segment.new(path)
          # Every file has to make sense without the ones before.
          @terms.clear
          @marks.clear
        end
        return if previous.nil?
        @sync && @healthy ? @replaced << previous : previous.close
      end

      # Otherwise, a file that was just created could be gone after a power failure.
      private def sync_directory : Nil
        File.open(@directory, &.fsync)
      rescue File::Error | IO::Error
        # Not every system can do this.
      end

      # Notes a write. It survives the end of the process after the next `commit`. The block returns which entry the
      # term of this one started after, if that is known.
      def add(slot : Int32, entry : Entry, & : -> Int64?) : Nil
        full = @mutex.synchronize do
          return if @file.nil? || !@healthy
          if @terms[slot]? != entry.term
            @terms[slot] = entry.term
            if base = yield
              record(Kind::Base, slot) do |io|
                put(io, entry.term)
                put(io, base)
              end
            end
          end
          record(Kind::Entry, slot) { |io| write_entry(io, entry) }
          @fresh[Run.new(slot, @copies[slot])] = entry.seq
          @buffer.size > BUFFER_BYTES
        end
        signal
        write_out if full
      end

      # Notes that the log of a slot starts over.
      def reset(slot : Int32) : Nil
        @mutex.synchronize do
          @copies[slot] += 1
          @terms.delete(slot)
          @marks.delete(slot)
          record(Kind::Reset, slot) { } unless @file.nil? || !@healthy
        end
      end

      private def signal : Nil
        select
        when @wake.send(nil)
        else
        end
      rescue Channel::ClosedError
      end

      # Waits until there is something to write.
      def wait : Nil
        @wake.receive?
      end

      private def record(kind : Kind, slot : Int32, & : IO ->) : Nil
        start = @buffer.pos
        @buffer.write_bytes(0_u32, IO::ByteFormat::LittleEndian)
        @buffer.write_bytes(0_u32, IO::ByteFormat::LittleEndian)
        @buffer.write_byte(kind.value)
        put(@buffer, slot)
        yield @buffer
        content = @buffer.to_slice[(start + 8)..]
        IO::ByteFormat::LittleEndian.encode(content.size.to_u32, @buffer.to_slice[start, 4])
        IO::ByteFormat::LittleEndian.encode(Digest::CRC32.checksum(content), @buffer.to_slice[start + 4, 4])
        @added += 1
      end

      private def put(io : IO, number : Int) : Nil
        io.write_bytes(number, IO::ByteFormat::LittleEndian)
      end

      private def write_entry(io : IO, entry : Entry) : Nil
        put(io, entry.seq)
        put(io, entry.term)
        put(io, (entry.time - Time::UNIX_EPOCH).total_seconds.floor.to_i64)
        put(io, entry.time.nanosecond)
        if id = entry.id
          io.write_byte(id.session.bytesize.to_u8)
          io.write(id.session.to_slice)
          put(io, id.number)
          put(io, id.oldest)
        else
          io.write_byte(0_u8)
        end
        io.write(entry.payload)
      end

      # Returns once everything that was added before survives the end of the process. If the disk
      # fails, writes are only as safe as they are without a journal, but nothing waits for it.
      # Raises after `close`, unless nothing was needed any more.
      def commit : Nil
        return if @removed
        raise IO::Error.new("The journal is closed") if @closed
        target = @mutex.synchronize { @added }
        return if @written >= target
        write_out(target)
      end

      private def write_out(target : Int64 = Int64::MAX) : Nil
        @writing.synchronize do
          # Someone else has done it in the meantime.
          return if @written >= target
          raise IO::Error.new("The journal is closed") if @closed
          file = @file
          return if file.nil? || !@healthy
          buffer, fresh, added = @mutex.synchronize do
            @spare.clear
            @buffer, @spare = @spare, @buffer
            fresh, @fresh = @fresh, Hash(Run, Int64).new
            {@spare, fresh, @added}
          end
          return if buffer.size == 0
          begin
            file.write(buffer.to_slice)
            @size += buffer.size
            @segments.last.runs.merge!(fresh)
            @unsynced.merge!(fresh) if @sync
            @written = added
          rescue ex : IO::Error
            fail(ex)
          end
          # A single large write shouldn't use up memory from now on.
          @spare = IO::Memory.new if @spare.size > 4 * BUFFER_BYTES
        end
      end

      # Returns once everything that was added before survives the end of the machine. Yields the
      # last write of each copy that this is new for, with its slot.
      def sync(& : Int32, Int64, Int64 ->) : Nil
        write_out
        done = @syncing.synchronize do
          files, runs = @writing.synchronize do
            file = @file
            return if @closed || !@healthy || file.nil? || (@unsynced.empty? && @replaced.empty?)
            replaced, @replaced = @replaced, Array(File).new
            unsynced, @unsynced = @unsynced, Hash(Run, Int64).new
            {replaced << file, unsynced}
          end
          begin
            files.each { |file| flush_to_disk(file) }
          rescue ex : IO::Error
            @writing.synchronize { fail(ex) unless @closed }
            next
          ensure
            files[...-1].each(&.close)
          end
          runs
        end
        done.try &.each { |run, seq| yield run.slot, run.copy, seq }
      end

      # The number of the current copy of a slot. Only certain while the slot is locked.
      def copy(slot : Int32) : Int64
        @mutex.synchronize { @copies[slot] }
      end

      private def flush_to_disk(file : File) : Nil
        {% if flag?(:darwin) %}
          # Otherwise, it may only be in the memory of the drive.
          return if LibC.fcntl(file.fd, F_FULLFSYNC, 0) == 0
        {% end %}
        file.fsync(flush_metadata: false)
      end

      F_FULLFSYNC = 51

      private def fail(ex : Exception) : Nil
        @healthy = false
        Log.error { "Writing to the journal in #{@directory}: #{ex.message}. Until that works again, writes are only in memory and in the object store" }
      end

      # Tries to write again after a failure. The block has to add everything once more that isn't
      # safe elsewhere. Returns whether it worked.
      def repair(& : ->) : Bool
        return true if @healthy
        begin
          @writing.synchronize do
            # Everything that matters is added once more.
            @replaced.each(&.close)
            @replaced.clear
            @unsynced.clear
            open_file
            @mutex.synchronize do
              @buffer.clear
              @fresh.clear
              @healthy = true
            end
          end
        rescue ex : IO::Error
          Log.debug { "The journal still can't be written: #{ex.message}" }
          return false
        end
        yield
        commit
        Log.info { "The journal in #{@directory} works again" } if @healthy
        @healthy
      end

      # Notes up to where the writes of a slot are in the object store, and confirmed.
      def mark(slot : Int32, settled : Int64, confirmed : Int64) : Nil
        @mutex.synchronize do
          return if @file.nil? || !@healthy || @marks[slot]? == {settled, confirmed}
          @marks[slot] = {settled, confirmed}
          record(Kind::Mark, slot) do |io|
            put(io, settled)
            put(io, confirmed)
          end
        end
        signal
      end

      # Deletes the files that nobody needs any more. The block returns whether everything up to
      # the given write of a slot is safe. It is called with nil for writes of a copy that isn't
      # there any more.
      def trim(& : Int32, Int64? -> Bool) : Nil
        @writing.synchronize do
          return if @file.nil? || !@healthy
          begin
            open_file if @size > FILE_BYTES
          rescue ex : IO::Error
            return fail(ex)
          end
          current = @segments.last
          @segments.reject! do |segment|
            next false if segment.same?(current)
            safe = segment.runs.all? do |run, last|
              current_copy = copy?(run)
              # The answer is about another copy if that has just changed.
              (yield run.slot, (last if current_copy)) && current_copy == copy?(run)
            end
            File.delete?(segment.path) if safe
            safe
          end
        end
      end

      # Whether the slot still has this copy.
      private def copy?(run : Run) : Bool
        @mutex.synchronize { @copies[run.slot] == run.copy }
      end

      # How much space the files take.
      def bytes : Int64
        @writing.synchronize { @segments.sum(0_i64) { |segment| File.info?(segment.path).try(&.size) || 0_i64 } }
      end

      # Stops writing. With `remove`, nothing in the files is needed any more. Otherwise, what
      # hasn't been written yet is given up.
      def close(remove : Bool = false) : Nil
        # Whoever waits for the disk still needs the files.
        @syncing.synchronize { @writing.synchronize { close_files(remove) } }
      end

      private def close_files(remove : Bool) : Nil
        unless @closed
          @removed = remove
          @closed = true
          file = @mutex.synchronize do
            @file.tap { @file = nil }
          end
          file.try(&.close)
          @replaced.each(&.close)
          @segments.each { |segment| File.delete?(segment.path) } if remove
          @lock.close
          @wake.close
        end
      end

      # --- Reading ---

      private def check_header(name : String) : Array(String)?
        line = File.open(File.join(@directory, name), &.gets('\n', 1024, chomp: false)) || ""
        # The process ended when it had just created the file.
        return unless line.ends_with?('\n')
        fields = line.chomp.split(' ', 3)
        format = fields[0] == FORMAT ? 1 : fields[0].lchop?("#{FORMAT}-").try(&.to_i?)
        raise Error.new("#{File.join(@directory, name)} isn't a journal") unless fields.size == 3 && format
        Storage::Format.check(format, @formats, "The journal #{File.join(@directory, name)}") if format > @formats.end
        unless fields[1] == @cluster
          raise Error.new("The journal in #{@directory} belongs to another cluster. Its writes would be lost here. Use another directory, or delete this one if they don't matter")
        end
        fields
      end

      # The writes of a copy while they are being read.
      private class Reading
        getter entries = Deque(Entry).new
        getter bases = Hash(Int64, Int64).new
        property confirmed = 0_i64

        def add(entry : Entry) : Nil
          previous = @entries.last?
          if previous && previous.term != entry.term
            @bases[entry.term] ||= entry.seq - 1
          end
          @entries << entry
        end

        def settle(seq : Int64) : Nil
          while (entry = @entries.first?) && entry.seq <= seq
            @entries.shift
          end
        end
      end

      # Reads what former runs of the node have left that wasn't safe yet as far as they knew. The
      # files stay until `trim` finds that it is. Has to be called before `start`.
      def leftovers : Array(Leftover)
        result = Array(Leftover).new
        readings = Hash(Int32, Reading).new { |hash, slot| hash[slot] = Reading.new }
        finish = ->(slot : Int32) do
          readings.delete(slot).try do |reading|
            result << Leftover.new(slot, reading.entries.to_a, reading.confirmed, reading.bases) unless reading.entries.empty?
          end
          nil
        end
        writer = ""
        names.each do |name|
          path = File.join(@directory, name)
          segment = Segment.new(path)
          @segments << segment
          header = check_header(name) || next
          node = header[2]
          @former_nodes << node
          # Another run of the node has other copies.
          readings.keys.each { |slot| finish.call(slot) } unless node == writer
          writer = node
          read_records(path) do |kind, slot, io|
            case kind
            in .reset?
              finish.call(slot)
            in .base?
              term, base = get(io), get(io)
              readings[slot].bases[term] = base
            in .mark?
              settled, confirmed = get(io), get(io)
              readings[slot].settle(settled)
              readings[slot].confirmed = Math.max(readings[slot].confirmed, confirmed)
            in .entry?
              entry = read_entry(io)
              last = readings[slot].entries.last?
              # Something is missing in between, because the disk failed.
              finish.call(slot) if last && entry.seq != last.seq + 1
              readings[slot].add(entry)
              segment.runs[Run.new(slot, -1_i64)] = entry.seq
            end
          end
        end
        readings.keys.each { |slot| finish.call(slot) }
        result
      end

      private def read_records(path : String, & : Kind, Int32, IO::Memory ->) : Nil
        File.open(path) do |file|
          file.gets('\n', 1024)
          loop do
            size = read_number(file) || break
            checksum = read_number(file) || break
            break damaged(path, file) if size < 5 || size > MAX_RECORD_BYTES || size > file.size - file.pos
            content = Bytes.new(size)
            file.read_fully(content)
            break damaged(path, file) if Digest::CRC32.checksum(content) != checksum
            # It is just as it was written, so it isn't damaged.
            kind = Kind.from_value?(content[0]) || raise Storage::FormatError.new("The journal #{path} has a kind of record that this version doesn't know (#{content[0]}). Use a newer version of Tremula")
            io = IO::Memory.new(content[1..], writable: false)
            yield kind, io.read_bytes(Int32, IO::ByteFormat::LittleEndian), io
          end
        end
      end

      private def read_number(file : File) : UInt32?
        file.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      rescue IO::EOFError
        nil
      end

      # That is normal for what was being written when the process or the machine failed.
      private def damaged(path : String, file : File) : Nil
        Log.warn { "#{path} ends with an incomplete record at #{file.pos} of #{file.size} bytes" }
      end

      private def get(io : IO) : Int64
        io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
      end

      private def read_entry(io : IO::Memory) : Entry
        seq, term, seconds = get(io), get(io), get(io)
        nanoseconds = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
        length = io.read_byte.not_nil!
        id = nil
        if length > 0
          session = io.read_string(length)
          id = WriteId.new(session, get(io), get(io))
        end
        payload = io.to_slice[io.pos..].dup
        Entry.new(seq, term, Time.unix(seconds) + nanoseconds.nanoseconds, payload, id)
      end
    end
  end
end
