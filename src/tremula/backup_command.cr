require "option_parser"
require "./config"
require "./storage/backup"

module Tremula
  # `tremula backup` and `tremula restore`. They work on object stores, not on running nodes.
  module BackupCommand
    class Usage < Error
    end

    # The exit status of `restore --strict` if everything was restored, but gates have objected to some of it.
    PROBLEMS = 3

    # Returns the exit status.
    def self.run(command : String, arguments : Array(String), output : IO = STDOUT) : Int32
      return restore(arguments, output) if command == "restore"
      backup(arguments, output)
      0
    end

    private def self.backup(arguments : Array(String), output : IO) : Nil
      store : String? = nil
      target : String? = nil
      name : String? = nil
      keep : Int32? = nil
      skip_damaged = list = false
      check : String? = nil

      parse(arguments, output) do |parser|
        parser.banner = "Usage: tremula backup --store=URI --to=URI [options]\n       tremula backup --to=URI --list | --verify=NAME"
        parser.on("--store=URI", "Object store of the cluster. Its nodes can be running or not") { |v| store = v }
        parser.on("--to=URI", "Where the backups are. Better not the bucket of the cluster") { |v| target = v }
        parser.on("--name=NAME", "Name of the backup (default: the time, such as 20260131T235959Z)") { |v| name = v }
        parser.on("--keep=N", "Afterwards, delete all but the last N backups") { |v| keep = v.to_i }
        parser.on("--skip-damaged", "Leave out slots of which something in the store is damaged, instead of failing") { skip_damaged = true }
        parser.on("--list", "Show all backups") { list = true }
        parser.on("--verify=NAME", "Read a backup, or the \"latest\", and check that it is complete and unharmed") { |v| check = v }
      end

      backups = Storage::Backup.new(open(target, "--to"))
      if list
        backups.list.each { |info| output.puts describe(info) }
      elsif wanted = check
        info = find(backups, wanted)
        writes = backups.verify(info)
        output.puts "#{describe(info)}: all of it can be read (#{writes} writes after the snapshots)"
      else
        source = open(store, "--store")
        info = (chosen = name) ? backups.create(source, chosen, skip_damaged) : backups.create(source, skip_damaged: skip_damaged)
        output.puts describe(info)
        keep.try { |count| backups.prune(count).each { |old| output.puts "Deleted #{old}" } }
      end
    end

    private def self.restore(arguments : Array(String), output : IO) : Int32
      source : String? = nil
      store : String? = nil
      name : String? = nil
      time : Time? = nil
      slots : Int32? = nil
      depth : Int32? = nil
      rules = Hash(String, Int32).new
      newest = strict = false
      examples = 20
      config = Config.new
      changes = Array(Proc(Config, Nil)).new

      parse(arguments, output) do |parser|
        parser.banner = "Usage: tremula restore --from=URI --store=URI [options]"
        parser.on("--from=URI", "Where the backups are") { |v| source = v }
        parser.on("--store=URI", "Object store of the new cluster. There must not be anything there yet") { |v| store = v }
        parser.on("--name=NAME", "The backup to use (default: the latest)") { |v| name = v }
        parser.on("--at=TIME", "Use the last backup from this time or before, such as 2026-01-31T23:59:59Z") { |v| time = Time.parse_rfc3339(v) }
        parser.on("--slots=N", "Divide the data into N slots (default: as before)") { |v| slots = v.to_i }
        parser.on("--default-depth=N", "Default namespace shard depth (default: as before)") { |v| depth = v.to_i }
        parser.on("--shard-depth=RULE", "Namespace shard depth rule, e.g. sessions=2 (repeatable). Replaces all former rules") do |v|
          prefix, separator, levels = v.partition('=')
          raise Usage.new("Invalid shard depth #{v.inspect} (expected PREFIX=N)") if separator.empty?
          rules[prefix] = levels.to_i
        end
        parser.on("--newest-format", "Use the newest storage format, which older versions of Tremula can't read (default: that of the backup)") { newest = true }
        parser.on("--config=FILE", "Take the options below from the configuration of the server") { |v| config = Config.load_file(v) }
        parser.on("--object-class=SPEC", "Class or gate of the new cluster, which is asked about all that was restored (repeatable). See tremula --help") do |v|
          changes << ->(target : Config) { target.object_classes << v; nil }
        end
        parser.on("--methods-only=PATTERN", "Objects that only their methods can change (repeatable)") { |v| changes << ->(target : Config) { target.methods_only << v; nil } }
        parser.on("--drop-gate=GATE", "Leave out a gate that the backup has, given as PATTERN=NAME (repeatable)") { |v| changes << ->(target : Config) { target.dropped_gates << v; nil } }
        parser.on("--object-instructions=N", "Instructions that a call of an object may take") { |v| changes << ->(target : Config) { target.object_instructions = v.to_i64; nil } }
        parser.on("--object-time=MS", "Milliseconds that it may take") { |v| changes << ->(target : Config) { target.object_time_ms = v.to_i64; nil } }
        parser.on("--examples=N", "How many objects with problems are shown (default: 20)") { |v| examples = v.to_i }
        parser.on("--strict", "Exit with status #{PROBLEMS} if gates object to anything. It is restored nevertheless") { strict = true }
      end
      raise Usage.new("--examples must be from 0 to 100000, not #{examples}") unless 0 <= examples <= 100_000
      # Whatever comes first, options are stronger than the file.
      changes.each(&.call(config))
      # If a component is no good, it is better to know that before anything is written.
      classes = config.load_classes
      at, chosen = time, name
      raise Usage.new("Use either --name or --at") if at && chosen

      backups = Storage::Backup.new(open(source, "--from"))
      info = at ? backups.latest(at) : find(backups, chosen || "latest")
      Log.warn { "Backup #{info.name} lacks the slots #{info.skipped.join(", ")}, which were damaged" } unless info.skipped.empty?
      target = open(store, "--store")
      manifest = backups.restore(info, target, slots, depth, rules.empty? ? nil : rules, newest, classes)
      output.puts "Restored #{describe(info)} into #{manifest.slot_count} slots. Start nodes with --store=#{store} to use it"
      return 0 if manifest.plugins.none?(&.checks?)
      fine = check(target, manifest, classes, examples, output)
      strict && !fine ? PROBLEMS : 0
    end

    # Asks the gates about everything that was restored. The last line is meant for scripts, so it always looks the same.
    private def self.check(store : Storage::ObjectStorage, manifest : Cluster::Manifest, classes : Objects::Classes, examples : Int32, output : IO) : Bool
      known = classes.plugins.map(&.key).to_set
      missing = manifest.plugins.select { |plugin| plugin.checks? && plugin.component && !known.includes?(plugin.key) }
      missing.each { |plugin| output.puts "Gate #{plugin.name} of #{plugin.pattern} wasn't given#{", so it wasn't asked" if plugin.report}. Use --object-class or --config" }
      result = Storage::Backup.check(store, manifest, classes, examples)
      result.problems.each do |problem|
        problem = problem.as(Hash(String, Value))
        output.puts "  #{problem["path"]}: #{problem["code"]} #{problem["problem"]} (gate #{problem["gate"]})"
      end
      more = result.refused + result.failed - result.problems.size
      output.puts "  and #{more} more" if more > 0
      complete = missing.none?(&.report)
      output.puts "gates checked=#{result.checked} refused=#{result.refused} failed=#{result.failed} complete=#{complete}"
      complete && result.refused == 0 && result.failed == 0
    rescue ex : Error | IO::Error | ObjectStore::Error
      output.puts "The data was restored, but it couldn't be checked: #{ex.message}"
      output.puts "gates checked=0 refused=0 failed=0 complete=false"
      false
    end

    private def self.find(backups : Storage::Backup, name : String) : Storage::Backup::Info
      name == "latest" ? backups.latest : backups.info(name)
    end

    private def self.describe(info : Storage::Backup::Info) : String
      damaged = ", without #{info.skipped.size} damaged slots" unless info.skipped.empty?
      "#{info.name}  #{info.created_at.to_rfc3339}  #{info.bytes.humanize_bytes}  #{info.slots.size} of #{info.manifest.slot_count} slots in use#{damaged}"
    end

    private def self.open(uri : String?, option : String) : Storage::ObjectStorage
      Storage::ObjectStorage.open(uri || raise Usage.new("#{option} is missing"))
    end

    private def self.parse(arguments : Array(String), output : IO, & : OptionParser ->) : Nil
      OptionParser.parse(arguments) do |parser|
        yield parser
        parser.on("--help", "Show help") { output.puts parser; exit }
        parser.missing_option { |option| raise Usage.new("#{option} needs a value") }
        parser.unknown_args { |rest| raise Usage.new("Unknown argument #{rest.first}") unless rest.empty? }
      end
    end
  end
end
