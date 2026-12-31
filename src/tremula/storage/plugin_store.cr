require "digest/sha256"
require "./object_storage"

module Tremula
  module Storage
    # The components of plugins and their settings. Each upload has a name of its own, which starts with the SHA-256
    # hash of what is in it: `HASH-RANDOM`. `Cluster::Manifest#uploads` says which one is used.
    #
    # The name of something that was deleted never comes back. So it does no harm if a node that was cut off, or a
    # request that was on its way for long, deletes it once more, even if the same has been uploaded again since.
    class PluginStore
      PREFIX = "plugins/"
      # The limit for either of them.
      MAX_BYTES = 16 * 1024 * 1024

      # There is nothing with this name.
      class MissingError < Error
      end

      def self.digest(bytes : Bytes) : String
        Digest::SHA256.hexdigest(bytes)
      end

      # The hash of what has this name.
      def self.digest_of(name : String) : String
        name.partition('-')[0]
      end

      def initialize(@storage : ObjectStorage, @prefix : String = PREFIX)
      end

      # Returns the name. That is `known`, which is written again if it is missing or damaged. Otherwise, it is one that is there
      # already, or a new one, but none of `leaving`, which are about to be deleted, and none that has just been deleted.
      def put(bytes : Bytes, known : String? = nil, leaving : Array(String)? = nil) : String
        raise ArgumentError.new("Components and settings can have at most #{MAX_BYTES} bytes, not #{bytes.size}") if bytes.size > MAX_BYTES
        digest = PluginStore.digest(bytes)
        name = known || find(digest, leaving).try { |found| found if there?(found) } || "#{digest}-#{Random::Secure.hex(8)}"
        write(name, bytes)
        name
      end

      private def there?(name : String) : Bool
        get(name)
        true
      rescue DamagedError
        true
      rescue MissingError
        false
      end

      # Writes it unless it is there, and unharmed.
      def write(name : String, bytes : Bytes) : Nil
        return if @storage.create("#{@prefix}#{name}", bytes)
        begin
          get(name)
        rescue DamagedError | MissingError
          buffer = Envelope.buffer(bytes.size)
          buffer.write(bytes)
          @storage.replace("#{@prefix}#{name}", buffer)
        end
      end

      # Something with this hash.
      def find(digest : String, leaving : Array(String)? = nil) : String?
        list("#{digest}-").find { |name| leaving.nil? || !leaving.includes?(name) }
      end

      # Raises `MissingError`, or `DamagedError` if it isn't what was stored.
      def get(name : String) : Bytes
        bytes = @storage.get?("#{@prefix}#{name}") || raise MissingError.new("The object store has no component or settings with the name #{name}")
        raise DamagedError.new("#{@prefix}#{name} in the object store is damaged: it has another hash") unless PluginStore.digest(bytes) == PluginStore.digest_of(name)
        bytes
      end

      # The names of all that is there.
      def list(start : String = "") : Array(String)
        @storage.list("#{@prefix}#{start}").map(&.lchop(@prefix))
      end

      def delete(names : Array(String)) : Nil
        @storage.delete(names.map { |name| "#{@prefix}#{name}" })
      end
    end
  end
end
