require "uri"
require "object-store"
require "object-store-s3"
require "object-store-gcs"
require "object-store-azure"
require "../errors"
require "./directory"

module TaskHive
  module Storage
    # The object store of a cluster, below an optional prefix.
    #
    # Everything the cluster keeps in it is written once under a new name, and "create
    # unless it exists" is the only thing that has to be atomic. Every backend has that,
    # unlike conditional replacement.
    class ObjectStorage
      @@memory = Hash(String, ObjectStore::MemoryObjectStore).new
      @@memory_mutex = Mutex.new

      getter label : String

      def initialize(@store : ObjectStore, @prefix : String = "", @label : String = "custom")
      end

      # Opens `file:///path`, `s3://bucket/prefix`, `gs://bucket/prefix`,
      # `az://container/prefix`, or `mem://name`, which exists only within this process.
      # Credentials come from the usual environment variables of each provider.
      def self.open(uri : String) : ObjectStorage
        scheme, separator, rest = uri.partition("://")
        raise ArgumentError.new("Expected a store URI such as file:///var/lib/taskhive, got #{uri.inspect}") if separator.empty? || rest.empty?
        case scheme
        when "file"
          Storage.make_directory(rest)
          new(ObjectStore::LocalObjectStore.new(root: rest, durable: true), label: uri)
        when "mem"
          name, prefix = split(rest)
          store = @@memory_mutex.synchronize { @@memory[name] ||= ObjectStore::MemoryObjectStore.new }
          new(store, prefix, uri)
        when "s3"
          bucket, prefix = split(rest)
          new(open_s3(bucket), prefix, uri)
        when "gs"
          new(ObjectStore::GCSObjectStore.from_uri(uri), label: uri)
        when "az", "azure", "abfs", "abfss"
          new(ObjectStore::AzureObjectStore.from_uri(uri), label: uri)
        else
          raise ArgumentError.new("Unknown kind of object store: #{scheme.inspect}")
        end
      end

      private def self.split(rest : String) : {String, String}
        name, _, prefix = rest.partition('/')
        prefix = prefix.strip('/')
        {name, prefix.empty? ? "" : "#{prefix}/"}
      end

      private def self.open_s3(bucket : String) : ObjectStore::S3ObjectStore
        endpoint = ENV["AWS_ENDPOINT_URL_S3"]? || ENV["AWS_ENDPOINT_URL"]?
        ObjectStore::S3ObjectStore.new(
          bucket: bucket,
          region: ENV["AWS_REGION"]? || ENV["AWS_DEFAULT_REGION"]? || "us-east-1",
          endpoint: endpoint,
          # A bucket name with dots doesn't match the wildcard certificate of its host.
          path_style: !endpoint.nil? || bucket.includes?('.'),
        )
      end

      def get?(name : String) : Bytes?
        attempt { @store.get_if_exists("#{@prefix}#{name}") }
      end

      # Up to `size` bytes from the start of an object, or nil if there is none.
      def head?(name : String, size : Int32) : Bytes?
        attempt do
          @store.get_range("#{@prefix}#{name}", 0_i64, size.to_i64)
        rescue ObjectStore::NotFoundError | File::NotFoundError
          nil
        end
      end

      # Returns false if the object exists already. After an error it may or may not have
      # been created, and may even appear later.
      def create(name : String, data : Bytes) : Bool
        attempt { @store.put_if_absent("#{@prefix}#{name}", data) }
      end

      # The names that start with `prefix`, sorted.
      def list(prefix : String) : Array(String)
        attempt { @store.list("#{@prefix}#{prefix}") }.map(&.lchop(@prefix)).sort!
      end

      def delete(names : Array(String)) : Nil
        attempt { @store.delete_many(names.map { |name| "#{@prefix}#{name}" }) } unless names.empty?
      end

      # --- Whether it can be reached ---

      @health = Mutex.new
      @succeeded_at = Time.instant
      # When the first request started that failed since the last one that worked.
      @failing_since : Time::Instant?
      # When each request started that has no answer yet.
      @open = Hash(Int64, Time::Instant).new
      @requests = 0_i64

      # For how long nothing has worked, though it was tried. A request without an answer counts from
      # its start, unless others work in the meantime.
      def outage : Time::Span
        @health.synchronize do
          # They are in the order in which they started.
          trouble = {@failing_since, @open.first_value?}.each.compact_map(&.itself).min? || return Time::Span.zero
          Time.instant - Math.max(trouble, @succeeded_at)
        end
      end

      private def attempt(&)
        started = Time.instant
        number = @health.synchronize do
          @open[@requests += 1] = started
          @requests
        end
        worked = false
        begin
          result = yield
          worked = true
          result
        ensure
          @health.synchronize do
            @open.delete(number)
            if worked
              @succeeded_at = Time.instant
              @failing_since = nil
            else
              @failing_since ||= started
            end
          end
        end
      end
    end
  end
end
