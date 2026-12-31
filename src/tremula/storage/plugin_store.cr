require "digest/sha256"
require "./object_storage"

module Tremula
  module Storage
    # The components of plugins and their settings, each under its SHA-256 hash. What is there never changes, so
    # all nodes that know the hash use the same.
    class PluginStore
      PREFIX = "plugins/"
      # The limit for either of them.
      MAX_BYTES = 16 * 1024 * 1024

      # There is nothing with this hash.
      class MissingError < Error
      end

      def initialize(@storage : ObjectStorage, @prefix : String = PREFIX)
      end

      # Returns the hash. If it is there already, but damaged, it is written again.
      def put(bytes : Bytes) : String
        raise ArgumentError.new("Components and settings can have at most #{MAX_BYTES} bytes, not #{bytes.size}") if bytes.size > MAX_BYTES
        digest = Digest::SHA256.hexdigest(bytes)
        return digest if @storage.create(name(digest), bytes)
        begin
          get(digest)
        rescue DamagedError | MissingError
          buffer = Envelope.buffer(bytes.size)
          buffer.write(bytes)
          @storage.replace(name(digest), buffer)
        end
        digest
      end

      # Raises `MissingError`, or `DamagedError` if it isn't what was stored.
      def get(digest : String) : Bytes
        bytes = @storage.get?(name(digest)) || raise MissingError.new("The object store has no component or settings with the hash #{digest}")
        raise DamagedError.new("#{name(digest)} in the object store is damaged: it has another hash") unless Digest::SHA256.hexdigest(bytes) == digest
        bytes
      end

      # The hashes of all that is there.
      def list : Array(String)
        @storage.list(@prefix).map(&.lchop(@prefix))
      end

      def delete(digests : Array(String)) : Nil
        @storage.delete(digests.map { |digest| name(digest) })
      end

      private def name(digest : String) : String
        "#{@prefix}#{digest}"
      end
    end
  end
end
