require "sync"
require "tremula/types"
require "./data/stream"

module Tremula
  # Manages live subscriptions for `stream.follow` and subtree `watch`,
  # delivering real-time events over `Wire::FrameType::Push`.
  class SubscriptionBroker
    enum Kind
      StreamFollow
      SubtreeWatch

      def event_name : String
        stream_follow? ? "stream" : "watch"
      end
    end

    def self.closed_event(kind : String, path : String, reason : String) : Hash(String, Value)
      Hash(String, Value){"kind" => kind, "event" => "closed", "path" => path, "reason" => reason}
    end

    class Subscription
      DEFAULT_QUEUE_CAPACITY = 256

      getter id : Int64
      getter kind : Kind
      getter path : String
      getter connection_id : UInt64

      @queue : Channel(Value)
      @callback : Value ->
      @closed = Atomic(Bool).new(false)
      @lagged = false

      def initialize(
        @id,
        @kind,
        @path,
        @connection_id,
        queue_capacity : Int32 = DEFAULT_QUEUE_CAPACITY,
        &@callback : Value ->
      )
        @queue = Channel(Value).new(queue_capacity)
        spawn drain_loop
      end

      # Non-blocking delivery, so slow consumers never stall mutations. A subscriber
      # that overflows its buffer is ended with a "lagged" event after the events
      # already queued: what it receives has no gaps, or it knows that it missed some.
      def deliver(event : Value) : Bool
        return false if @closed.get
        select
        when @queue.send(event)
          true
        else
          @lagged = true
          close
          false
        end
      rescue Channel::ClosedError
        false
      end

      def close : Nil
        return if @closed.swap(true)
        @queue.close
      end

      private def drain_loop : Nil
        while event = @queue.receive?
          begin
            @callback.call(event)
          rescue
            close
            return
          end
        end
        if @lagged
          @callback.call(SubscriptionBroker.closed_event(@kind.event_name, @path, "lagged")) rescue nil
        end
      end
    end

    @next_id : Int64 = 0_i64
    @count = Atomic(Int32).new(0)
    @dropped = Atomic(Int64).new(0_i64)
    @by_id = Hash(Int64, Subscription).new
    @stream_subs = Hash(String, Array(Subscription)).new
    @watch_subs = Hash(String, Array(Subscription)).new
    @by_connection = Hash(UInt64, Array(Int64)).new
    @lock = Sync::RWLock.new

    def subscribe_stream(path : String, connection_id : UInt64, queue_capacity : Int32 = Subscription::DEFAULT_QUEUE_CAPACITY, &callback : Value ->) : Int64
      @lock.write do
        id = (@next_id += 1)
        sub = Subscription.new(id, Kind::StreamFollow, path, connection_id, queue_capacity, &callback)
        @by_id[id] = sub
        @count.set(@by_id.size, :relaxed)
        (@stream_subs[path] ||= Array(Subscription).new) << sub
        (@by_connection[connection_id] ||= Array(Int64).new) << id
        id
      end
    end

    def subscribe_watch(path : String, connection_id : UInt64, queue_capacity : Int32 = Subscription::DEFAULT_QUEUE_CAPACITY, &callback : Value ->) : Int64
      @lock.write do
        id = (@next_id += 1)
        sub = Subscription.new(id, Kind::SubtreeWatch, path, connection_id, queue_capacity, &callback)
        @by_id[id] = sub
        @count.set(@by_id.size, :relaxed)
        (@watch_subs[path] ||= Array(Subscription).new) << sub
        (@by_connection[connection_id] ||= Array(Int64).new) << id
        id
      end
    end

    def unsubscribe(sub_id : Int64) : Bool
      @lock.write do
        remove_unlocked(sub_id)
      end
    end

    def unsubscribe_connection(connection_id : UInt64) : Nil
      return if @count.get(:relaxed) == 0
      @lock.write do
        if ids = @by_connection.delete(connection_id)
          ids.each { |id| remove_unlocked(id, skip_conn_cleanup: true) }
        end
      end
    end

    # Ends the subscriptions to paths that the block returns true for.
    def end_subscriptions(reason : String, & : String -> Bool) : Nil
      return if @count.get(:relaxed) == 0
      ending = @lock.read { @by_id.values }.select { |sub| yield sub.path }
      ending.each { |sub| sub.deliver(SubscriptionBroker.closed_event(sub.kind.event_name, sub.path, reason)) }
    end

    def publish_stream_entry(path : String, entry : Data::StreamEntry) : Nil
      return if @count.get(:relaxed) == 0
      targets = @lock.read do
        @stream_subs[path]?.try(&.dup)
      end
      return unless targets && !targets.empty?

      event = Hash(String, Value).new(initial_capacity: 5)
      event["kind"] = "stream"
      event["event"] = "entry"
      event["path"] = path
      event["id"] = entry.id.to_s
      event["payload"] = entry.payload

      targets.each do |sub|
        @dropped.add(1_i64, :relaxed) unless sub.deliver(event)
      end
    end

    def publish_mutation(path : String, op : String, value : Value = nil) : Nil
      return if @count.get(:relaxed) == 0
      watchers = Array(Subscription).new
      closed_streams = Array(Subscription).new

      @lock.read do
        # A change above the watched path affects it as much as one below it.
        @watch_subs.each do |watch_path, subs|
          if path_matches_prefix?(path, watch_path) || path_matches_prefix?(watch_path, path)
            watchers.concat(subs)
          end
        end

        # Replacing a stream or anything above it ends the stream as deleting does.
        if op.in?("del", "flush", "set", "expired")
          @stream_subs.each do |stream_path, subs|
            if op == "flush" || path_matches_prefix?(stream_path, path)
              closed_streams.concat(subs)
            end
          end
        end
      end

      unless watchers.empty?
        event = Hash(String, Value).new(initial_capacity: 5)
        event["kind"] = "watch"
        event["event"] = "change"
        event["op"] = op
        event["path"] = path
        event["value"] = value unless value.nil?
        watchers.each do |sub|
          @dropped.add(1_i64) unless sub.deliver(event)
        end
      end

      unless closed_streams.empty?
        closed_streams.each do |sub|
          event = SubscriptionBroker.closed_event("stream", sub.path, op.in?("flush", "expired") ? op : "del")
          @dropped.add(1_i64) unless sub.deliver(event)
        end
      end
    end

    @[AlwaysInline]
    def subscription_count : Int32
      @count.get
    end

    @[AlwaysInline]
    def dropped_events : Int64
      @dropped.get
    end

    private def remove_unlocked(sub_id : Int64, skip_conn_cleanup : Bool = false) : Bool
      sub = @by_id.delete(sub_id) || return false
      @count.set(@by_id.size)
      sub.close
      bucket = sub.kind == Kind::StreamFollow ? @stream_subs : @watch_subs
      if list = bucket[sub.path]?
        list.delete(sub)
        bucket.delete(sub.path) if list.empty?
      end
      unless skip_conn_cleanup
        if conn_ids = @by_connection[sub.connection_id]?
          conn_ids.delete(sub_id)
          @by_connection.delete(sub.connection_id) if conn_ids.empty?
        end
      end
      true
    end

    private def path_matches_prefix?(path : String, prefix : String) : Bool
      return true if prefix == "." || prefix.empty?
      return true if path == prefix
      return true if path.starts_with?("#{prefix}.")
      return true if path.starts_with?("#{prefix}[")
      false
    end
  end
end
