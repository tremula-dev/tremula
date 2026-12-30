require "sync"
require "uri"
require "object-store"
require "object-store-s3"
require "object-store-gcs"
require "object-store-azure"
require "tremula/errors"
require "../histogram"
require "./directory"
require "./envelope"

module Tremula
  module Storage
    # The object store of a cluster, below an optional prefix.
    #
    # Everything the cluster keeps in it is written once under a new name, and "create
    # unless it exists" is the only thing that has to be atomic. Every backend has that,
    # unlike conditional replacement.
    class ObjectStorage
      @@memory = Hash(String, ObjectStore::MemoryObjectStore).new
      @@memory_mutex = Sync::Mutex.new

      getter label : String

      # Which formats this node can read, and the one that it writes.
      property formats : Range(Int32, Int32) = Format::ALL
      property format : Int32 = Format::OLDEST

      def initialize(@store : ObjectStore, @prefix : String = "", @label : String = "custom")
      end

      # Opens `file:///path`, `s3://bucket/prefix`, `gs://bucket/prefix`,
      # `az://container/prefix`, or `mem://name`, which exists only within this process.
      # Credentials come from the usual environment variables of each provider.
      def self.open(uri : String) : ObjectStorage
        scheme, separator, rest = uri.partition("://")
        raise ArgumentError.new("Expected a store URI such as file:///var/lib/tremula, got #{uri.inspect}") if separator.empty? || rest.empty?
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

      # Raises `DamagedError` if the object isn't what was stored.
      def get?(name : String) : Bytes?
        verified(name) do
          bytes = repeated(Operation::Get) { @store.get_if_exists("#{@prefix}#{name}") } || return nil
          Envelope.unwrap(name, bytes, @formats)
        end
      end

      # The part of an object that was stored as its head, or nil if there is no such object. `size` is
      # how much to read at first, which should normally be enough.
      def head?(name : String, size : Int32) : Bytes?
        verified(name) do
          bytes = repeated(Operation::Get) do
            @store.get_range("#{@prefix}#{name}", 0_i64, size.to_i64)
          rescue ObjectStore::NotFoundError | File::NotFoundError
            nil
          end
          return nil unless bytes
          Envelope.head?(name, bytes, @formats) || begin
            bytes = repeated(Operation::Get) { @store.get_if_exists("#{@prefix}#{name}") } || return nil
            Envelope.head?(name, bytes, @formats) || raise DamagedError.new("#{name} in the object store is damaged: it is too short")
          end
        end
      end

      # Returns false if the object exists already. After an error it may or may not have
      # been created, and may even appear later. The first `head` bytes can be read on their own.
      def create(name : String, data : Bytes, head : Int32 = 0) : Bool
        create_object(name, Envelope.wrap(data, @format, head))
      end

      # The same for what was written into an `Envelope.buffer`, which isn't copied.
      def create(name : String, buffer : IO::Memory, head : Int32 = 0) : Bool
        create_object(name, Envelope.seal(buffer.to_slice, @format, head))
      end

      private def create_object(name : String, bytes : Bytes) : Bool
        sent = 0
        created = repeated(Operation::Create, bytes.size) do
          sent += 1
          @store.put_if_absent("#{@prefix}#{name}", bytes)
        end
        # The first of several requests can have worked without an answer.
        created || (sent > 1 && repeated(Operation::Get) { @store.get_if_exists("#{@prefix}#{name}") } == bytes)
      end

      # Writes an object no matter what is there. Only for repairs: nothing else ever changes.
      def replace(name : String, buffer : IO::Memory) : Nil
        bytes = Envelope.seal(buffer.to_slice, @format)
        repeated(Operation::Create, bytes.size) { @store.put("#{@prefix}#{name}", bytes) }
      end

      # How often something has been found to be damaged.
      @damaged = Atomic(Int64).new(0_i64)

      def damaged : Int64
        @damaged.get
      end

      # Reads something once more if it is damaged. Maybe that only happened on the way.
      private def verified(name : String, & : -> Bytes) : Bytes
        begin
          yield
        rescue DamagedError
          yield
        end
      rescue ex : DamagedError
        @damaged.add(1)
        raise ex
      end

      # The names that start with `prefix`, sorted.
      def list(prefix : String) : Array(String)
        repeated(Operation::List) { @store.list("#{@prefix}#{prefix}") }.map(&.lchop(@prefix)).sort!
      end

      def delete(names : Array(String)) : Nil
        attempt(Operation::Delete) { @store.delete_many(names.map { |name| "#{@prefix}#{name}" }) } unless names.empty?
      end

      # --- Whether it can be reached ---

      enum Operation
        Get
        Create
        List
        Delete
      end

      # How long requests took, by operation, and how many of them failed.
      getter durations : Hash(Operation, Histogram) = Operation.values.to_h { |operation| {operation, Histogram.new} }
      @failures = Hash(Operation, Int64).new(0_i64)

      def failures : Hash(Operation, Int64)
        @health.synchronize { @failures.dup }
      end

      @health = Sync::Mutex.new
      @succeeded_at = Time.instant
      # When the first request started that failed since the last one that worked.
      @failing_since : Time::Instant?
      # When each open request becomes overdue, allowing transfer time for large objects.
      @open = Hash(Int64, Time::Instant).new
      @requests = 0_i64
      @probing = Atomic(Bool).new(false)

      # Throughput floor used to give large uploads/downloads grace time before counting as an outage.
      OUTAGE_BYTES_PER_SECOND = 2 * 1024 * 1024

      # For how long nothing has worked, though it was tried. A request without an answer counts once
      # past its expected transfer time, unless others work in the meantime.
      def outage : Time::Span
        @health.synchronize do
          now = Time.instant
          overdue = @open.each_value.select { |due| due <= now }.min?
          trouble = {@failing_since, overdue}.each.compact_map(&.itself).min? || return Time::Span.zero
          Math.max(now - Math.max(trouble, @succeeded_at), Time::Span.zero)
        end
      end

      # Whether an open request is overdue even though nothing has failed yet.
      def slow_open? : Bool
        @health.synchronize do
          return false if @failing_since
          now = Time.instant
          @open.each_value.any? { |due| due <= now }
        end
      end

      # Checks whether the store still answers small requests, so one slow transfer
      # doesn't look like an outage.
      def probe : Nil
        return if @probing.swap(true)
        spawn do
          begin
            attempt(Operation::Get) { @store.get_if_exists("#{@prefix}probe") }
          rescue
          ensure
            @probing.set(false)
          end
        end
      end

      # When to send a request again that has no answer. Even good object stores need seconds for one in some
      # thousand requests, and all writes of a node would wait for that. Large objects get more time.
      REPEAT_AFTER     = {250.milliseconds, 1.second}
      BYTES_PER_SECOND = 20 * 1024 * 1024
      # So that a slow object store doesn't get even more to do.
      MAX_REPEATED = 8

      @repeated = Atomic(Int64).new(0_i64)
      @repeating = Atomic(Int32).new(0)

      # How many requests were sent again.
      def repeated_requests : Int64
        @repeated.get
      end

      # Runs the block again if it takes too long, and returns what is there first. It only fails if all fail.
      private def repeated(operation : Operation, size : Int32 = 0, &block : -> T) : T forall T
        results = Channel(T | Exception).new(REPEAT_AFTER.size + 1)
        start = -> do
          spawn do
            result = begin
              attempt(operation, size) { block.call }
            rescue ex
              ex
            end
            results.send(result)
          end
          nil
        end
        start.call
        running, extra = 1, 0
        started = Time.instant
        allowance = (size / BYTES_PER_SECOND).seconds
        begin
          loop do
            result = if (wait = REPEAT_AFTER[extra]?) && @repeating.get < MAX_REPEATED
                       select
                       when answer = results.receive then answer
                       when timeout(Math.max(started + wait + allowance - Time.instant, Time::Span.zero))
                         extra += 1
                         running += 1
                         @repeating.add(1)
                         @repeated.add(1_i64)
                         start.call
                         next
                       end
                     else
                       results.receive
                     end
            return result unless result.is_a?(Exception)
            running -= 1
            raise result if running == 0
          end
        ensure
          @repeating.sub(extra)
        end
      end

      private def attempt(operation : Operation, size : Int32 = 0, &)
        started = Time.instant
        due = size > 0 ? started + (size / OUTAGE_BYTES_PER_SECOND).seconds : started
        number = @health.synchronize do
          @open[@requests += 1] = due
          @requests
        end
        worked = false
        begin
          result = yield
          worked = true
          result
        ensure
          @durations[operation].add(Time.instant - started)
          @health.synchronize do
            @failures[operation] += 1 unless worked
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
