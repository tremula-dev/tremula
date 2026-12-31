require "../commands/dispatcher"
require "tremula/paths"
require "../shard"
require "./slot_log"
require "../objects/change"

module Tremula
  module Cluster
    # Which primary wrote which part of a slot. A slot goes on from wherever its new primary
    # was, so writes that only another copy had aren't part of it. This tells which those are.
    #
    # Part of the slot's data: it only depends on the recorded writes.
    class Lineage
      # Nobody is away for longer than this many changes of the primary.
      MAX_TERMS = 64

      # The writes of a term, which start after `base`. `version` is that of the slot at the
      # time.
      private record Era, term : Int64, base : Int64, version : UInt64

      @eras = Array(Era).new

      # Has to be called before a write is made, with the version of the slot at the time.
      def note(term : Int64, seq : Int64, version : UInt64) : Nil
        return if @eras.last?.try(&.term) == term
        @eras << Era.new(term, seq - 1, version)
        @eras.shift if @eras.size > MAX_TERMS
      end

      # Whether the slot, which ends with `last_seq`, has a write. Nil if that was too long ago
      # to know.
      def include?(term : Int64, seq : Int64, last_seq : Int64) : Bool?
        first = @eras.first?
        return last_seq == 0 ? false : nil if first.nil?
        return first.base == 0 || seq > first.base ? false : nil if term < first.term
        index = @eras.index { |era| era.term == term } || return false
        @eras[index].base < seq <= last_of(index, last_seq)
      end

      # What a term started after. Nil if that isn't known.
      def base(term : Int64) : Int64?
        @eras.reverse_each { |era| return era.base if era.term == term }
      end

      # The version of the slot when it had nothing after `seq`, or an earlier one.
      def version_after(seq : Int64, last_seq : Int64, current : UInt64) : UInt64
        @eras.each_with_index { |era, i| return era.version if last_of(i, last_seq) > seq }
        current
      end

      # The last write that both the slot and a copy have that went on with `seq` in `term`, which the slot lacks. The
      # numbers after that are for different writes.
      def common(term : Int64, seq : Int64, last_seq : Int64) : Int64
        index = @eras.rindex { |era| era.term <= term }
        last = index ? last_of(index, last_seq) : @eras.first?.try(&.base) || 0_i64
        Math.min(seq - 1, last)
      end

      private def last_of(index : Int32, last_seq : Int64) : Int64
        @eras[index + 1]?.try(&.base) || last_seq
      end

      def clear : Nil
        @eras.clear
      end

      def to_value : Value
        @eras.map { |era| ([era.term, era.base, era.version.to_i64] of Value).as(Value) }
      end

      def load(value : Value) : Nil
        @eras = value.as(Array(Value)).map do |raw|
          term, base, version = raw.as(Array(Value))
          Era.new(term.as(Int64), base.as(Int64), version.as(Int64).to_u64)
        end
      end
    end

    # Writes of a copy that was dropped. The slot may have gone on without them.
    class LostWrites
      getter slot : Int32
      getter entries : Array(Entry)
      # Up to where they are known to have been confirmed.
      getter confirmed : Int64

      def initialize(@slot : Int32, @entries : Array(Entry), @confirmed : Int64 = 0_i64)
      end

      # If the slot has the last one, it has all of them.
      def last : Entry
        @entries.last
      end

      def bytes : Int64
        @entries.sum(0_i64, &.bytes)
      end
    end

    # Paths, to find out whether something in an object is among them, or something that the object is in.
    class PathSet
      @paths = Set(String).new
      @above = Set(String).new

      def <<(path : String) : self
        return self unless @paths.add?(path)
        each_above(path) { |above| @above << above }
        self
      end

      def related?(object : String) : Bool
        return false if @paths.empty?
        return true if @paths.includes?(object) || @above.includes?(object) || @paths.includes?(".")
        each_above(object) { |above| return true if @paths.includes?(above) }
        false
      end

      def clear : Nil
        @paths.clear
        @above.clear
      end

      private def each_above(path : String, & : String ->) : Nil
        index = path.size
        while index = path.rindex('.', index - 1)
          break if index == 0
          yield path[0, index]
        end
      end
    end

    # Decides what is left to do of writes that a slot has gone on without.
    #
    # They were confirmed, so they count, but so does what has happened since. Writes that add
    # something are always made up for. Those that replace or remove something only are if the
    # slot hasn't changed there: otherwise, they come before that change, which replaced what
    # they did.
    class Salvage
      ADDING = Set{
        "incr", "decr", "incr_float", "toggle", "list.push", "set.add", "stream.add", "stream.group.create",
        "stream.group.ack", "zset.add", "zset.incr", "bloom.add", "hll.add", "hll.merge", "ts.add", "bit.set",
      }
      # Making these twice isn't the same as making them once.
      COUNTING = Set{"incr", "decr", "incr_float", "toggle", "list.push", "stream.add", "zset.incr", Objects::APPLY}
      # These are about a moment that is over.
      PASSING = Set{"sweep", "touch", "lease.acquire", "lease.renew", "lease.release", Objects::GUARD}

      # Whether all of a write could be made up for.
      getter? complete = true

      # `since` is the version of the shard that the lost writes were based on. `replaced` tells
      # whether something that isn't there was removed since then. `own` tells whether a version
      # comes from other lost writes. `broken` gets the paths of what was left out although later calls may have
      # seen it, because those have to be left out, too. `touched` tells whether anything has changed an
      # object that these writes haven't seen.
      def initialize(@shard : Shard, @dispatcher : Commands::Dispatcher, @since : UInt64, @own : UInt64 -> Bool, @replaced : Shard::Path -> Bool, @broken : PathSet = PathSet.new, @touched : String -> Bool = ->(_object : String) { true })
      end

      # Whether some of a write was left out, because it may have been repeated already.
      getter? doubtful = false

      # The writes that take the place of a lost one that was made at `time`. If it `may` have been
      # `repeated` already, only those are made that do no harm then.
      def plan(request : Wire::Request, time : Time, may_be_repeated : Bool = false) : Array(Wire::Request)
        @complete = true
        @doubtful = false
        result = Array(Wire::Request).new
        operations = request.op == "batch" ? Commands::Schema.batch_ops(request) : [request]
        if may_be_repeated
          certain = operations.reject { |operation| COUNTING.includes?(operation.op) }
          @doubtful = certain.size < operations.size
          # Later calls have seen what this one did.
          operations.each { |operation| operation.path.try { |path| @broken << path } if operation.op == Objects::APPLY }
          operations = certain
        end
        operations.each { |operation| add(operation, time, result) }
        result
      end

      private def add(request : Wire::Request, time : Time, result : Array(Wire::Request)) : Nil
        return if PASSING.includes?(request.op)
        return add_call(request, time, result) if request.op == Objects::APPLY
        path = request.path || "."
        # Conditions were met at the time.
        opts = settle_times(request, time).reject("nx", "xx", "if_version")
        # What has come since must not have to go for these.
        opts = opts.reject("max_len", "max_age_ms") if ADDING.includes?(request.op)
        if (exact = request.resolved_segments) && !BinaryPath.plain?(exact)
          # What takes its place would need a path as text.
          @complete = false
          known = exact.take_while { |segment| segment.is_a?(Pathological::KeySegment) && segment.key.each_byte.all? { |byte| Paths.key_byte?(byte) } }
          @broken << Paths.join(known) unless known.empty?
          return
        end
        segments = Paths.parse(path)
        changed = changed?(segments)
        value = request.value
        if changed && request.op.in?("set", "merge")
          return add_children(request.op, segments, value, opts, result)
        elsif changed && !ADDING.includes?(request.op)
          @complete = false
          return
        elsif changed && request.op == "zset.add"
          value = new_members(path, value.as(Array(Value)))
          return if value.empty?
        elsif changed && request.op == "stream.add"
          # It has to come after what is there now.
          opts = opts.reject("id")
        end
        result << Wire::Request.new(request.op, request.path, value, opts.empty? ? nil : opts)
      end

      # What a call has changed fits together, and to what it found, so it is all or nothing. In contrast to
      # other writes, it doesn't matter which part of the object something else has changed since.
      #
      # That goes for what a class did when something expired, too: later calls have recorded values that
      # include it, so it must not be done once more. And what a call has removed may have expired since, which
      # must not count as well.
      private def add_call(request : Wire::Request, time : Time, result : Array(Wire::Request)) : Nil
        object = request.path.not_nil!
        path = Paths.parse(object)
        version, exact = @shard.nearest_version(path)
        if @broken.related?(object) || (version > @since && (exact ? @touched.call(object) : @replaced.call(path)))
          @broken << object
          # What was over then is over here, too, so the class takes care of it.
          @complete = false unless Objects.expiry?(request)
          return
        end
        result << Objects.late(request, time)
      end

      # Times count from when the write was made.
      private def settle_times(request : Wire::Request, time : Time) : Hash(String, Value)
        opts = request.opts.try(&.dup) || Hash(String, Value).new
        if ttl = opts.delete("ttl_ms").as?(Int64)
          opts["expires_at"] ||= time + ttl.milliseconds
        end
        opts["timestamp_ms"] ||= time.to_unix_ms if request.op == "ts.add"
        opts
      end

      # Writes those parts of a map that nobody else has changed.
      private def add_children(op : String, path : Shard::Path, value : Value, opts : Hash(String, Value), result : Array(Wire::Request)) : Nil
        unless value.is_a?(Hash(String, Value))
          @complete = false
          return
        end
        value.each do |key, child|
          child_path = path + [Pathological::KeySegment.new(key).as(Pathological::PathSegment)]
          if changed?(child_path)
            add_children(op, child_path, child, opts, result)
          elsif key.each_byte.all? { |byte| Paths.key_byte?(byte) }
            result << Wire::Request.new(op, Paths.join(child_path), child, opts.empty? ? nil : opts)
          else
            # Not every key can be part of a path.
            result << Wire::Request.new("merge", path.empty? ? "." : Paths.join(path), Hash(String, Value){key => child})
          end
        end
      end

      # Leaves out members that have a score.
      private def new_members(path : String, entries : Array(Value)) : Array(Value)
        entries.select do |entry|
          member, _ = entry.as(Array(Value))
          fresh = @dispatcher.execute(Wire::Request.new("zset.score", path, member)).nil?
          @complete = false unless fresh
          fresh
        end
      end

      # Whether something else than lost writes has changed the path or anything below it.
      private def changed?(path : Shard::Path) : Bool
        version, exact = @shard.nearest_version(path)
        return false if version <= @since
        exact ? !@own.call(version) : @replaced.call(path)
      end
    end

    class Slot
      # What was salvaged by this primary: versions and sequence numbers, and the term that the last one of these
      # writes was from. A term has the same writes everywhere, so those of other terms may know nothing of them.
      private record Salvaged, versions : Range(UInt64, UInt64), seqs : Range(Int64, Int64), term : Int64

      # How many writes were made up for, and how many of them only in part or not at all: because
      # of newer changes, or because it isn't known whether they were repeated already.
      record SalvageResult, outcome : Outcome, applied : Int32, conflicts : Int32, abandoned : Int32 = 0

      # What is left to do for a lost write.
      private record Repair, entry : Entry, requests : Array(Wire::Request), complete : Bool, doubtful : Bool

      @lineage = Lineage.new
      @salvaged = Array(Salvaged).new
      # See `Salvage#initialize`.
      @broken = PathSet.new
      # Called with writes that other copies may lack, when this copy is dropped. It is called
      # with the slot locked, so it must not wait.
      property on_lost : Proc(LostWrites, Nil)?

      # Keeps the writes of this copy that may be nowhere else.
      private def set_aside : Nil
        callback = @on_lost || return
        return if @role.none? || @log.last_seq <= @settled
        entries = @log.after(Math.max(@settled, @log.start_seq)) || return
        callback.call(LostWrites.new(@id, entries, confirmed)) unless entries.empty?
      end

      # Whether this primary has a write. Nil if it isn't the primary.
      def holds?(term : Int64, seq : Int64) : Bool?
        synchronize { writable? ? @lineage.include?(term, seq, @log.last_seq) != false : nil }
      end

      # Makes up for the writes among `entries` that this primary lacks. They are known to have been
      # confirmed up to `confirmed`, so nobody has repeated these.
      def salvage(entries : Array(Entry), now : Time, confirmed : Int64 = 0_i64) : SalvageResult
        synchronize do
          return SalvageResult.new(REFUSED, 0, 0) unless writable?
          lost = entries.reject { |entry| present?(entry) }
          return SalvageResult.new(Outcome.new(true, nil, @log.last_seq, @term), 0, 0) if lost.empty?

          first_version, first_seq = @shard.version, @log.last_seq
          # What to do depends on what is there before any of them.
          repairs = plan(lost, now, confirmed)
          conflicts = 0
          repairs.each do |repair|
            before = @log.last_seq
            # Something may just have been refused that these have seen.
            requests = repair.requests.reject { |request| request.op == Objects::APPLY && @broken.related?(request.path.not_nil!) }
            done = make_up(requests, salvage_id(repair.entry), now) && requests.size == repair.requests.size
            conflicts += 1 unless done && repair.complete
            # Later primaries have to know that it was dealt with, too.
            note_salvaged(repair.entry, now) if @log.last_seq == before && !(done && repair.complete && !repair.doubtful)
          end
          @salvaged << Salvaged.new(first_version + 1..@shard.version, first_seq + 1..@log.last_seq, lost.last.term) if @log.last_seq > first_seq
          SalvageResult.new(Outcome.new(true, nil, @log.last_seq, @term, @log.last_seq > first_seq), lost.size, conflicts, repairs.count(&.doubtful))
        end
      end

      # Records something that has no effect, except that this write counts as dealt with.
      private def note_salvaged(entry : Entry, now : Time) : Nil
        lost = BinaryPath.decode(entry.payload)
        path : String? = nil
        Commands::Schema.each_path(lost) { |used| path ||= used }
        request = Wire::Request.new("touch", path || return)
        version = @shard.version
        response = @shard.record(now) { |time| @dispatcher.execute(request, replaying: true, now: time) }
        return if response.is_a?(ClientError)
        id = own_id(entry)
        log_write(request, version, id)
        @history.add(id, @log.last_seq, response, @shard.clock)
      end

      private def present?(entry : Entry) : Bool
        return true if @lineage.include?(entry.term, entry.seq, @log.last_seq) != false
        # Another copy may have had it, too, or the client has sent it again.
        @history.applied?(salvage_id(entry)) || @history.applied?(own_id(entry))
      end

      # The same for all copies of the write.
      private def salvage_id(entry : Entry) : WriteId
        entry.id || own_id(entry)
      end

      private def own_id(entry : Entry) : WriteId
        WriteId.new("~lost.#{entry.term}", entry.seq, entry.seq)
      end

      private def plan(lost : Array(Entry), now : Time, confirmed : Int64) : Array(Repair)
        # The first ones may have come before.
        common = @lineage.common(lost.first.term, lost.first.seq, @log.last_seq)
        since = @lineage.version_after(common, @log.last_seq, @shard.version)
        # Only looked up if needed.
        known = Array(Set(String)).new
        replaced = ->(path : Shard::Path) do
          known << paths_replaced_after(common) if known.empty?
          paths = known[0]
          paths.includes?(".") || (1..path.size).any? { |size| paths.includes?(Paths.join(path[0, size])) }
        end
        own = ->(version : UInt64) { @salvaged.any?(&.versions.includes?(version)) }
        others = [] of PathSet?
        touched = ->(object : String) do
          others << paths_touched_after(common, lost.first.term) if others.empty?
          others[0].try(&.related?(object)) != false
        end
        salvage = Salvage.new(@shard, @dispatcher, since, own, replaced, @broken, touched)
        lost.map do |entry|
          # A client that got no answer may have sent it again, which isn't remembered forever.
          doubt = entry.seq > confirmed && entry.id.try { |id| @history.forgotten?(id, entry.time, now) } == true
          requests = salvage.plan(BinaryPath.decode(entry.payload), entry.time, doubt)
          Repair.new(entry, requests, salvage.complete?, salvage.doubtful?)
        end
      end

      # The paths that were removed or replaced since then, as far as the log goes back.
      private def paths_replaced_after(seq : Int64) : Set(String)
        result = Set(String).new
        @log.after(Math.max(seq, @log.start_seq)).try &.each do |entry|
          next if @salvaged.any?(&.seqs.includes?(entry.seq))
          request = BinaryPath.decode(entry.payload)
          operations = request.op == "batch" ? Commands::Schema.batch_ops(request) : [request]
          operations.each do |operation|
            case operation.op
            when Objects::APPLY then Objects.replaced_by(operation) { |path| result << path }
            when Objects::GUARD, "sweep"
            else
              result << (operation.path || ".") unless Salvage::ADDING.includes?(operation.op)
            end
          end
        end
        result
      end

      # What anything else than earlier writes of the same lost `term` has changed since then. Nil if the log doesn't go
      # back that far.
      private def paths_touched_after(seq : Int64, term : Int64) : PathSet?
        return if @log.start_seq > seq
        entries = @log.after(seq) || return
        result = PathSet.new
        entries.each do |entry|
          next if @salvaged.any? { |salvaged| salvaged.term == term && salvaged.seqs.includes?(entry.seq) }
          request = BinaryPath.decode(entry.payload)
          next if request.op.in?("sweep", "touch", Objects::GUARD)
          Commands::Schema.each_path(request) { |path| result << path }
        end
        result
      end

      # Returns false if that isn't possible any more.
      private def make_up(requests : Array(Wire::Request), id : WriteId, now : Time) : Bool
        return true if requests.empty?
        # Gates may have changed their mind because of what has happened since. That is a conflict, then.
        requests = requests.map(&.by(Wire::Request::Caller::REPAIR))
        if requests.size > 1
          batch = Wire::Request.new("batch", value: requests.map(&.to_value.as(Value))).by(Wire::Request::Caller::REPAIR)
          return true unless apply(batch, now, id).is_a?(ClientError)
        end
        # At least those that still work.
        failed = requests.select { |request| apply(request, now, id).is_a?(ClientError) }
        failed.each { |request| note_broken(request) }
        failed.empty?
      end

      private def note_broken(request : Wire::Request) : Nil
        path = request.path || "."
        children = request.value.as?(Hash(String, Value)) if request.op == "merge"
        return @broken << path unless children
        children.each_key { |key| @broken << (path == "." ? key : "#{path}.#{key}") }
      end
    end
  end
end
