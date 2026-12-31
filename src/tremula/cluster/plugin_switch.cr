require "./node"

module Tremula
  module Cluster
    # Changing what is attached to objects while the cluster is in use (`plugin.*`).
    #
    # The node that gets the command says in the manifest what there should be (`PluginSwitch`), and waits until all
    # nodes have loaded that. It has the primaries check what is there already, and then publishes a second manifest,
    # which makes it so. A primary judges with what its own manifest says, so the switch is only over once every node has
    # put that manifest into effect, or can't confirm anything any more, as when a slot gets another primary. If anything
    # goes wrong before the second manifest, the switch is cancelled, by this node or by others, and nothing has changed.
    class Node
      # Called with the name of each phase of a switch once that is reached. For specs.
      property on_switch : Proc(String, Nil)?
      # The changes that this node is carrying out: switches by their ids, and cleanups by their first hash.
      @own_changes = Set(String).new
      @own_changes_mutex = Sync::Mutex.new

      # How long this node tries to publish something if the others don't answer, or the object store.
      DECIDE_MS = 10_000_i64
      # How many problems an error or a result describes.
      SWITCH_EXAMPLES = 20_i64

      private def execute_plugin(request : Wire::Request) : Commands::Response
        opts = request.opts || Hash(String, Value).new
        case request.op
        when "plugin.put"    then put_plugin(request.value)
        when "plugin.attach" then attach_plugin(opts)
        when "plugin.detach" then detach_plugin({opts["pattern"].as(String), opts["name"].as(String)})
        when "plugin.prune"  then prune_plugins
        else                      list_plugins
        end
      end

      private def check_plugin_format : Nil
        return if @manifest.format >= Storage::Format::PLUGINS
        # Another node may have done the upgrade a moment ago.
        refresh_manifest
        return if @manifest.format >= Storage::Format::PLUGINS
        raise ClientError.new("ERR", "Plugins need format #{Storage::Format::PLUGINS}, but the cluster uses format #{@manifest.format}, which older versions know as well. Once all nodes have this version, run `upgrade` in `tremula shell`")
      end

      private def put_plugin(value : Value) : Value
        check_plugin_format
        bytes = value.as?(Bytes) || value.as?(String).try(&.to_slice) || raise ClientError.new("BADREQUEST", "plugin.put needs bytes or text")
        digest = Storage::PluginStore.digest(bytes)
        manifest = refresh_manifest
        # What only a pending change refers to may have been deleted before that began, so its name can't be used again.
        known = manifest.uploads[digest]? if (manifest.plugins + manifest.former).any?(&.blobs.includes?(digest))
        @plugin_store.put(bytes, known, manifest.cleanup.try(&.blobs))
        Hash(String, Value){"digest" => digest, "bytes" => bytes.size.to_i64}
      rescue ex : ArgumentError
        raise ClientError.new("TOOBIG", ex.message || "")
      rescue ex : IO::Error | ObjectStore::Error
        raise ClientError.new("NOSTORE", "The object store can't be reached: #{ex.message}")
      end

      private def refresh_manifest : Manifest
        @control.refresh
        adopt
        @manifest
      rescue ex : IO::Error | ObjectStore::Error
        raise ClientError.new("NOSTORE", "The object store can't be reached: #{ex.message}")
      end

      # --- Attaching ---

      private def attach_plugin(opts : Hash(String, Value)) : Value
        check_plugin_format
        manifest = refresh_manifest
        plugin = describe_plugin(opts, manifest)
        force = opts["force"]? == true
        if @manifest.plugins.includes?(plugin) && @manifest.pending.nil?
          # Perhaps this repeats a request whose answer got lost, so other nodes may not know it, yet.
          return result_of(plugin, false, unconfirmed: await_effect(@manifest.epoch))
        end

        @on_switch.try(&.call("described"))
        switch(plugin, manifest.versions(plugin.key)) do |id|
          await_plugins(id)
          @on_switch.try(&.call("ready"))
          # Something that is only counted needs no check, and what is part of Tremula has nothing against what is there.
          digests = [plugin.digest] if plugin.checks? && !plugin.report && plugin.component
          before = digests.try { |list| check_before(plugin, list, force) }
          @on_switch.try(&.call("checked"))
          epoch = activate(id)
          @on_switch.try(&.call("active"))
          unconfirmed = await_effect(epoch)
          # What has changed between the check and that wasn't judged by this plugin.
          late = check_late(digests, before) if digests && before
          result_of(plugin, true, before, late, unconfirmed)
        end
      end

      # The switch has happened, so nothing that goes wrong here may look as if it hadn't.
      private def check_late(digests : Array(String), before : Summary) : Summary
        late = Summary.new
        check_slots(@slots, ".", SWITCH_EXAMPLES, digests, before, late)
      rescue ex : ClientError | IO::Error | ObjectStore::Error
        late.not_nil!.tap(&.problem = ex.message || ex.class.name)
      end

      # What the options of a command stand for. What they don't say stays as it is.
      private def describe_plugin(opts : Hash(String, Value), manifest : Manifest) : Objects::Plugin
        key = {opts["pattern"].as(String), opts["name"].as(String)}
        current = manifest.plugins.find(&.key.==(key))
        if opts["former"]? == true
          return manifest.former.find(&.key.==(key)) || raise ClientError.new("BADPLUGIN", "There was no other version of #{key[1]} for #{key[0]} before")
        end
        component, settings = hash_of(opts, "component"), hash_of(opts, "settings", removable: true)
        if component.nil? && current.nil?
          return Objects::MethodsGate.new(pattern_of(key[0])).plugin if key[1] == Objects::MethodsGate::NAME
          raise ClientError.new("BADPLUGIN", "#{key[1]} isn't attached to #{key[0]} yet, so it needs a component")
        end
        mode = opts["mode"]?.as?(String)
        raise ClientError.new("BADREQUEST", "The mode must be enforce or report, not #{mode}") unless mode.in?(nil, "enforce", "report")
        return current if current && current.component.nil? && component.nil?
        # What is part of Tremula has none of these.
        base = current if current.try(&.component)
        instructions = opts["instructions"]?.as?(Int64) || base.try(&.instructions) || Objects::Limits.new.instructions.to_i64
        raise ClientError.new("BADREQUEST", "instructions must be from 1000 to 100000000000, not #{instructions}") unless 1_000 <= instructions <= 100_000_000_000
        isolated = opts["isolated"]?.as?(Bool)
        isolated = base.try(&.isolated) || false if isolated.nil?
        report = mode ? mode == "report" : base.try(&.report) || false
        kept = settings.nil?
        settings = kept ? base.try(&.settings) : settings.presence
        plugin = Objects::Plugin.new(key[0], key[1], component || base.try(&.component), settings, report: report, instructions: instructions, isolated: isolated)
        begin
          inspect_component(plugin, manifest)
        rescue ex : ClientError
          raise ex unless ex.code == "BADPLUGIN" && settings && kept && component
          raise ClientError.new(ex.code, "#{ex.detail}. It got the settings that were there before. Give others, or none with settings=\"\"")
        end
      end

      # Something that can be removed is an empty text then.
      private def hash_of(opts : Hash(String, Value), name : String, removable : Bool = false) : String?
        hash = opts[name]?.as?(String) || return
        return hash if removable && hash.empty?
        raise ClientError.new("BADREQUEST", "#{name} must be a hash from plugin.put") unless hash.matches?(/\A[0-9a-f]{64}\z/)
        hash
      end

      private def pattern_of(text : String) : Objects::Pattern
        Objects::Pattern.new(text)
      rescue ex : ArgumentError
        raise ClientError.new("BADREQUEST", ex.message || "")
      end

      # Finds out what a component is for, and whether it can be used at all.
      private def inspect_component(plugin : Objects::Plugin, manifest : Manifest) : Objects::Plugin
        limits = Objects::Limits.new(instructions: plugin.instructions.to_u64, isolated: plugin.isolated)
        component = stored_blob(name_of_blob(plugin.component.not_nil!, manifest))
        settings = plugin.settings.try { |hash| stored_blob(name_of_blob(hash, manifest)) }
        pattern = pattern_of(plugin.pattern)
        found = compile { Objects::ObjectClass.new(pattern, component, limits, plugin.name, settings) }
        plugin.copy_with(interfaces: found.plugin.interfaces)
      rescue ex : Awsm::Error::Base | Objects::Failure
        raise ClientError.new("BADPLUGIN", "#{plugin.name} can't be used for #{plugin.pattern}: #{ex.message}")
      end

      # What plugins refer to with this hash, or something that was uploaded and isn't about to be deleted.
      private def name_of_blob(hash : String, manifest : Manifest) : String
        manifest.uploads[hash]? || @plugin_store.find(hash, manifest.cleanup.try(&.blobs)) ||
          raise ClientError.new("BADPLUGIN", "The object store has no component or settings with the hash #{hash}. Use plugin.put")
      rescue ex : IO::Error | ObjectStore::Error
        raise ClientError.new("NOSTORE", "The object store can't be reached: #{ex.message}")
      end

      private def stored_blob(name : String) : Bytes
        @plugin_store.get(name)
      rescue ex : Storage::DamagedError | Storage::PluginStore::MissingError
        raise ClientError.new("BADPLUGIN", "#{ex.message}. Use plugin.put")
      rescue ex : IO::Error | ObjectStore::Error
        raise ClientError.new("NOSTORE", "The object store can't be reached: #{ex.message}")
      end

      # The new plugin takes the place of the one with the same name. Others come last, except that what is part of
      # Tremula is asked before all components, because it takes the least.
      private def with_plugin(plugins : Array(Objects::Plugin), plugin : Objects::Plugin) : Array(Objects::Plugin)
        plugins = plugins.dup
        if index = plugins.index(&.key.==(plugin.key))
          plugins[index] = plugin
        elsif plugin.component.nil?
          plugins.insert(plugins.index(&.component) || plugins.size, plugin)
        else
          plugins << plugin
        end
        Objects::Classes.check(plugins)
        plugins
      rescue ex : ArgumentError
        raise ClientError.new("BADPLUGIN", ex.message || "")
      end

      # Raises if there is something already that the plugin wouldn't accept.
      private def check_before(plugin : Objects::Plugin, digests : Array(String), force : Bool) : Summary
        summary = check_slots(@slots, ".", SWITCH_EXAMPLES, digests)
        return summary if summary.fine? || force
        examples = summary.problems.first(3).map { |problem| problem.as(Hash(String, Value)).try { |fields| "#{fields["path"]}: #{fields["problem"]}" } }
        more = summary.refused + summary.failed - examples.size
        examples << "#{more} more" if more > 0
        raise ClientError.new(
          "INVALIDDATA",
          "#{plugin.name} would refuse #{summary.refused} of the #{summary.checked} objects that are there already, and failed for #{summary.failed}. Nothing was changed. " \
          "Repair them, use mode=report, or force it. #{examples.join("; ")}"
        )
      end

      # --- The switch ---

      # Prepares a switch, and yields its id. Whatever happens in the block, nothing of it is left afterwards.
      # `known` are the versions that `plugin` was derived from.
      private def switch(plugin : Objects::Plugin, known : {Objects::Plugin?, Objects::Plugin?}, & : String -> Value) : Value
        id = Random::Secure.hex(8)
        own_change(id) do
          names = plugin.blobs.to_h { |hash| {hash, name_of_blob(hash, @manifest)} }
          decide do |draft|
            next false if draft.pending.try(&.id) == id
            draft.pending.try { |other| raise busy(other) }
            # Otherwise, this would take back what another change has just done, or go back too far.
            raise ClientError.new("SWITCHING", "Somebody else has just changed #{plugin.name} of #{plugin.pattern}. Nothing was changed") unless draft.versions(plugin.key) == known
            names.each do |hash, name|
              name = draft.uploads[hash] ||= name
              if draft.cleanup.try(&.blobs.includes?(name))
                raise ClientError.new("SWITCHING", "Somebody is just deleting its component or settings. Use plugin.put again")
              end
            end
            draft.pending = PluginSwitch.new(id, @id, with_plugin(draft.plugins, plugin))
            true
          end
          @on_switch.try(&.call("pending"))
          # Nobody deletes them from here on, but somebody may have before. The nodes that have them loaded wouldn't notice.
          # Once they are there now, they stay: a cleanup is only over when all that it was about is gone, and nothing ever
          # gets one of these names again.
          pending = still_pending(@manifest, id)
          plugin.blobs.each { |hash| stored_blob(@manifest.uploads[hash]? || raise busy(pending)) }
          yield id
        ensure
          cancel_switch(id)
        end
      end

      private def own_change(id : String, & : -> T) : T forall T
        @own_changes_mutex.synchronize { @own_changes << id }
        begin
          yield
        ensure
          @own_changes_mutex.synchronize { @own_changes.delete(id) }
          # In case it is still in the manifest.
          signal(@plugin_news)
        end
      end

      private def own_change?(id : String) : Bool
        @own_changes_mutex.synchronize { @own_changes.includes?(id) }
      end

      private def busy(other : PluginSwitch) : ClientError
        node = @manifest.nodes[other.node]?.try(&.name) || other.node
        ClientError.new("SWITCHING", "Node #{node} is changing the plugins already. Only one can at a time")
      end

      # Publishes a change, and tries again for a while if it isn't clear whether that has worked. So the block has to
      # recognise what it has done.
      private def decide(& : Manifest -> Bool) : Nil
        deadline = Cluster.clock + DECIDE_MS
        loop do
          return change { |draft| yield draft }
        rescue ex : Control::UnknownOutcome | NoQuorum | IO::Error | ObjectStore::Error
          raise ClientError.new("TRYAGAIN", "This can't be decided at the moment: #{ex.message}") if @closed || Cluster.clock > deadline
          pause(100.milliseconds)
        end
      end

      # Waits until all nodes have what they need. Raises if one can't use it, or if it takes too long.
      private def await_plugins(id : String) : Nil
        deadline = Cluster.clock + @settings.switch_timeout.total_milliseconds.to_i64
        loop do
          manifest = @manifest
          pending = still_pending(manifest, id)
          pending.problems.each do |node, problem|
            raise ClientError.new("BADPLUGIN", "Node #{name_of(node)} can't use it, so nothing was changed. #{problem}")
          end
          lacking = manifest.nodes.keys.reject { |node| manifest.ready?(node, pending.plugins) }
          return if lacking.empty?
          raise ClientError.new("ERR", "This node is being stopped") if @closed
          if Cluster.clock > deadline
            names = lacking.map { |node| name_of(node) }.join(", ")
            raise ClientError.new("NOTREADY", "Not all nodes were ready within #{@settings.switch_timeout.total_seconds.to_i} s, so nothing was changed. Missing: #{names}")
          end
          await_change(50.milliseconds)
        end
      end

      private def still_pending(manifest : Manifest, id : String) : PluginSwitch
        pending = manifest.pending
        return pending if pending && pending.id == id
        raise ClientError.new("SWITCHING", "Other nodes have cancelled this, because they didn't hear from this one. Nothing was changed")
      end

      private def name_of(node : String) : String
        @manifest.nodes[node]?.try(&.name) || node
      end

      # Makes a pending switch final. Returns the epoch since which it is.
      private def activate(id : String) : Int64
        loop do
          target = still_pending(@manifest, id).plugins
          complete = done = false
          decide do |draft|
            pending = draft.pending
            # An attempt before this one has worked after all.
            next false if done = pending.nil? && draft.plugins == target
            pending = still_pending(draft, id)
            # Nodes that have come later may still lack something. They have no slots then.
            next false unless complete = draft.slots.all? { |slot| slot.holders.all? { |node| draft.ready?(node, pending.plugins) } }
            draft.switch(pending.plugins)
            draft.pending = nil
            draft.sole = nil
            true
          end
          return @manifest.epoch if complete || done
          await_plugins(id)
          await_change(50.milliseconds)
        end
      end

      # Waits until every node has a manifest in effect, or can't do anything any more without it. Returns the names of
      # those that aren't known to.
      private def await_effect(epoch : Int64) : Array(String)
        deadline = Cluster.clock + @settings.switch_timeout.total_milliseconds.to_i64
        waiting = @manifest.nodes.keys.reject(@id)
        dropped = false
        loop do
          manifest = @manifest
          waiting.reject! do |id|
            node = manifest.nodes[id]?
            # What it has done since then isn't confirmed.
            next dropped = true if node.nil? || node.suspended
            effective?(node, manifest, epoch)
          end
          break if waiting.empty? || @closed || Cluster.clock > deadline
          await_change(50.milliseconds)
        end
        # For so long, a node may answer reads that has lost the others.
        pause(@settings.max_staleness) if dropped
        waiting.map { |id| name_of(id) }
      end

      private def effective?(node : NodeInfo, manifest : Manifest, epoch : Int64) : Bool
        ask(node, Council.manifest_request(manifest), patience: 2.seconds).as(Int64) >= epoch
      rescue ClientError | IO::Error
        false
      end

      private def cancel_switch(id : String) : Nil
        return unless @manifest.pending.try(&.id) == id
        decide do |draft|
          next false unless draft.pending.try(&.id) == id
          draft.pending = nil
          true
        end
      rescue ex
        # Some node will.
        Log.warn { "Can't cancel a change of the plugins yet: #{ex.message}" }
      end

      private def result_of(plugin : Objects::Plugin, changed : Bool, before : Summary? = nil, late : Summary? = nil, unconfirmed = Array(String).new) : Value
        result = Hash(String, Value){"digest" => plugin.digest, "changed" => changed, "unconfirmed" => unconfirmed.map(&.as(Value))}
        result["before"] = before.to_value if before
        result["late"] = late.to_value if late
        result
      end

      # --- Detaching ---

      # Nobody has to be ready for that, so it takes only one manifest.
      private def detach_plugin(key : {String, String}) : Value
        check_plugin_format
        found = false
        decide do |draft|
          # It may be gone because of an attempt before this one.
          next false unless draft.plugins.any?(&.key.==(key))
          found = true
          draft.pending.try { |other| raise busy(other) }
          draft.switch(draft.plugins.reject(&.key.==(key)))
          draft.sole = nil
          true
        end
        raise ClientError.new("BADPLUGIN", "There is no #{key[1]} for #{key[0]}") unless found
        Hash(String, Value){"changed" => true, "unconfirmed" => await_effect(@manifest.epoch).map(&.as(Value))}
      end

      # --- What there is ---

      private def list_plugins : Value
        manifest = refresh_manifest
        used = manifest.uploads.values.to_set
        stored = @plugin_store.list.group_by { |name| Storage::PluginStore.digest_of(name) }.map do |hash, names|
          Hash(String, Value){"digest" => hash, "used" => names.any? { |name| used.includes?(name) }}.as(Value)
        end
        result = Hash(String, Value){
          "plugins" => manifest.plugins.map { |plugin| describe(plugin, manifest).as(Value) },
          "stored"  => stored,
        }
        manifest.pending.try do |pending|
          news = pending.plugins.reject { |plugin| manifest.plugins.includes?(plugin) }
          problems = Hash(String, Value).new
          pending.problems.each { |node, problem| problems[name_of(node)] = problem }
          result["pending"] = Hash(String, Value){"node" => name_of(pending.node), "plugins" => news.map { |plugin| describe(plugin, manifest).as(Value) }, "problems" => problems}
        end
        result
      rescue ex : IO::Error | ObjectStore::Error
        raise ClientError.new("NOSTORE", "The object store can't be reached: #{ex.message}")
      end

      private def describe(plugin : Objects::Plugin, manifest : Manifest) : Hash(String, Value)
        fields = plugin.to_value.as(Hash(String, Value))
        fields["digest"] = plugin.digest
        fields["missing_on"] = manifest.nodes.reject { |id, _| manifest.ready?(id, [plugin]) }.map { |_, node| node.name.as(Value) }
        manifest.former.find(&.key.==(plugin.key)).try { |former| fields["former"] = former.to_value }
        fields
      end

      # --- Cleaning up ---

      # Deletes the components and settings that nothing refers to. What is about to go is in the manifest before, so that
      # nobody starts to use it in the meantime.
      private def prune_plugins : Value
        check_plugin_format
        stored = begin
          @plugin_store.list
        rescue ex : IO::Error | ObjectStore::Error
          raise ClientError.new("NOSTORE", "The object store can't be reached: #{ex.message}")
        end
        unused = Array(String).new
        # Set before it is in the manifest, or else this node could take it for one that was left behind.
        id = Random::Secure.hex(8)
        own_change("cleanup") do
          decide do |draft|
            unused = stored - draft.uploads.values
            next false if unused.empty?
            if cleanup = draft.cleanup
              next false if cleanup.node == "#{@id}/#{id}"
              raise ClientError.new("SWITCHING", "Somebody is doing this already")
            end
            draft.cleanup = PluginCleanup.new("#{@id}/#{id}", unused)
            true
          end
          @on_switch.try(&.call("cleanup"))
          finish_cleanup(PluginCleanup.new("#{@id}/#{id}", unused)) unless unused.empty?
        end
        left = (stored - unused).map { |name| Storage::PluginStore.digest_of(name) }
        Hash(String, Value){"deleted" => (unused.map { |name| Storage::PluginStore.digest_of(name) }.uniq! - left).map(&.as(Value))}
      end

      private def finish_cleanup(cleanup : PluginCleanup) : Nil
        @plugin_store.delete(cleanup.blobs)
        decide do |draft|
          next false unless draft.cleanup == cleanup
          draft.cleanup = nil
          true
        end
      rescue ex : IO::Error | ObjectStore::Error
        raise ClientError.new("NOSTORE", "Not everything could be deleted yet: #{ex.message}. That will be done later")
      end

      # Takes care of what nodes have left behind that don't respond any more, or that this one couldn't finish.
      private def finish_for_others : Nil
        manifest = @manifest
        manifest.pending.try { |pending| cancel_switch(pending.id) if abandoned?(manifest, pending.node, pending.id) }
        @silent_since = nil if manifest.nodes.each_value.none?(&.suspended)
        manifest.cleanup.try { |cleanup| finish_cleanup(cleanup) if abandoned?(manifest, cleanup.node.rpartition('/')[0], "cleanup") }
      end

      private def abandoned?(manifest : Manifest, node : String, change : String) : Bool
        return !own_change?(change) if node == @id
        info = manifest.nodes[node]?
        return false unless (info.nil? || info.suspended) && manifest.voters.first? == @id
        # A node that was only silent for a moment goes on with it.
        since = @silent_since
        @silent_since = since = {node, Cluster.clock} unless since && since[0] == node
        info.nil? || Cluster.clock - since[1] > @settings.switch_timeout.total_milliseconds
      end

      # Since when a node that has left something behind hasn't been heard.
      @silent_since : {String, Int64}?
    end
  end
end
