require "./node"

module Tremula
  module Cluster
    # What is attached to objects. The manifest says that, and the object store has the components and settings. Each
    # node loads them in advance, and only then takes part in what needs them.
    class Node
      # What the slots use. Belongs to the manifest that is in effect.
      getter classes : Objects::Classes
      @plugin_store : Storage::PluginStore
      # Everything that this node has ready, by the digests of the plugins. Never changed in place.
      @loaded : Hash(String, Objects::Loaded)
      # What can't be used, why not, and when to try again.
      @unusable = Hash(String, {String, Int64}).new
      # The switch that this is about, if there was one. The next one starts anew: what was missing may be there by then.
      @tried : String?
      # Held while something is loaded, so that this happens only once.
      @loading = Sync::Mutex.new
      # Compiling takes a while, in which its thread does nothing else. Everything that answers other nodes has to go on.
      @compiler = Background::Lane.new("tremula-plugins")
      # Wakes the fiber that takes care of them.
      @plugin_news = Channel(Nil).new(1)

      # A component that can't be used may only have failed because of this node, and not because of what it is.
      RELOAD_AFTER_MS = 30_000_i64
      # Something that is missing may be put back.
      LOOK_AFTER_MS = 1_000_i64

      private def manage_plugins : Nil
        await(@plugin_news, @settings.poll_interval)
        return if @closed || !@joined || @manifest.format < Storage::Format::PLUGINS
        manifest = @manifest
        load_plugins(manifest)
        report_plugins
        finish_for_others
        forget_plugins(manifest)
      end

      # Loads all that is attached, or is about to be, and isn't here yet. Raises if the object store can't be reached.
      private def load_plugins(manifest : Manifest) : Nil
        found = false
        pending = manifest.pending.try(&.id)
        if pending && pending != @tried
          @unusable.clear
          @tried = pending
        end
        manifest.all_plugins.each do |plugin|
          next if plugin.component.nil? || @loaded.has_key?(plugin.digest)
          _, again_at = @unusable[plugin.digest]? || {"", 0_i64}
          next if Cluster.clock < again_at
          load_plugin(plugin, manifest)
          found = true
        rescue ex : ArgumentError | Storage::DamagedError | Storage::PluginStore::MissingError
          Log.error { "Can't load #{plugin.name} of #{plugin.pattern}: #{ex.message}" } unless @unusable.has_key?(plugin.digest)
          @unusable[plugin.digest] = {ex.message || "it can't be loaded", Cluster.clock + (ex.is_a?(ArgumentError) ? RELOAD_AFTER_MS : LOOK_AFTER_MS)}
        end
      ensure
        # Even if there are more that couldn't be read.
        @adopting.synchronize { arrange_plugins } if found
      end

      private def load_plugin(plugin : Objects::Plugin, manifest : Manifest) : Objects::Loaded
        digest = plugin.digest
        @loading.synchronize do
          @loaded[digest]? || begin
            component = referred_blob(plugin.component.not_nil!, manifest)
            settings = plugin.settings.try { |hash| referred_blob(hash, manifest) }
            loaded = compile { Objects::Loaded.new(plugin, component, settings, @settings.plugin_instances) }
            all = @loaded.dup
            all[digest] = loaded
            @loaded = all
            @unusable.delete(digest)
            loaded
          end
        end
      end

      private def referred_blob(hash : String, manifest : Manifest) : Bytes
        @plugin_store.get(manifest.uploads[hash]? || raise Storage::PluginStore::MissingError.new("The cluster doesn't know where #{hash} is"))
      end

      # Runs the block where it holds up nobody else.
      private def compile(&block : -> T) : T forall T
        result = Channel(T | Exception).new(1)
        @compiler.start("tremula compiler") do
          result.send(begin
            block.call
          rescue ex
            ex
          end)
        end
        value = result.receive
        value.is_a?(Exception) ? raise(value) : value
      end

      # Has the slots use what the manifest says. Called with `@adopting`.
      private def arrange_plugins : Nil
        @classes = classes = Objects::Classes.arrange(@manifest.plugins, @loaded)
        @slots.each(&.classes = classes)
      end

      # Gives back the memory of what isn't attached any more.
      private def forget_plugins(manifest : Manifest) : Nil
        used = manifest.all_plugins.map(&.digest).to_set
        return if @loaded.each_key.all? { |digest| used.includes?(digest) }
        before = @loading.synchronize do
          # Something may have been loaded for what comes next.
          return unless @manifest.same?(manifest) && @control.manifest.same?(manifest)
          all = @loaded
          @loaded = all.select { |digest, _| used.includes?(digest) }
          all
        end
        before.each { |digest, loaded| loaded.object_class.try(&.retire) unless used.includes?(digest) }
        @unusable.select! { |digest, _| used.includes?(digest) }
      end

      # The plugins of a manifest that this node can use.
      private def ready_plugins(manifest : Manifest) : Array(String)
        manifest.all_plugins.select(&.component).map(&.digest).select { |digest| @loaded.has_key?(digest) }.sort!
      end

      # Tells the others what is ready here, and what isn't going to be.
      private def report_plugins : Nil
        return unless news?(@manifest)
        change do |draft|
          next false unless draft.nodes.has_key?(@id) && news?(draft)
          draft.ready[@id] = ready_plugins(draft)
          problem = pending_problem(draft)
          draft.pending.try { |pending| draft.pending = pending.copy_with(problems: pending.problems.merge({@id => problem})) if problem }
          true
        end
      end

      private def news?(manifest : Manifest) : Bool
        known = manifest.ready[@id]? || Array(String).new
        return true unless known.sort == ready_plugins(manifest)
        !!manifest.pending.try { |pending| !pending.problems.has_key?(@id) && pending_problem(manifest) }
      end

      private def pending_problem(manifest : Manifest) : String?
        pending = manifest.pending
        return unless pending && pending.id == @tried
        pending.plugins.each { |plugin| @unusable[plugin.digest]?.try { |problem, _| return "#{plugin.name} of #{plugin.pattern}: #{problem}" } }
        nil
      end

      # --- The options of the server ---

      # Uploads what the options say, if they matter.
      private def offer_plugins : Nil
        offer_plugins(@control.manifest) if @control.manifest.sole.in?("", @name)
      end

      private def offer_plugins(manifest : Manifest) : Nil
        leaving = manifest.cleanup.try(&.blobs)
        @settings.classes.each_blob do |bytes|
          hash = Storage::PluginStore.digest(bytes)
          @offered[hash] = @plugin_store.put(bytes, manifest.uploads[hash]?, leaving)
        end
      end

      # Where the components and settings of the options are, by their hashes.
      @offered = Hash(String, String).new

      # What is part of joining.
      private def prepare_plugins(draft : Manifest) : Nil
        return if draft.format < Storage::Format::PLUGINS
        names = draft.nodes.each_value.map(&.name).to_set
        draft.sole = draft.sole.in?("", @name) && names == Set{@name} ? @name : nil
        options = @settings.classes.plugins
        if draft.sole && !options.empty? && draft.pending.nil? && draft.plugins != options
          # What they need was uploaded only if this was so before, too, and may be about to be deleted by now.
          leaving = draft.cleanup.try(&.blobs) || Array(String).new
          offer_plugins(draft) if options.any?(&.blobs.any? { |hash| (name = @offered[hash]?).nil? || leaving.includes?(name) })
          draft.switch(options)
          options.each(&.blobs.each { |hash| draft.uploads[hash] ||= @offered[hash] })
        end
        draft.ready[@id] = ready_plugins(draft)
      end

      # Says so if the options of this node have no effect.
      private def compare_plugins(manifest : Manifest) : Nil
        ignored = @settings.classes.plugins.reject { |plugin| manifest.plugins.includes?(plugin) }
        return if ignored.empty?
        names = ignored.map { |plugin| "#{plugin.name} of #{plugin.pattern}" }.join(", ")
        Log.warn { "The options of this node differ from what is attached to objects in the cluster: #{names}. The cluster decides. Use `plugin` in `tremula shell` to change it" }
      end
    end
  end
end
