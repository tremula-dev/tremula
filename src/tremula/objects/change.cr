require "../engine"
require "../engine_index"
require "../pubsub"
require "../shard_objects"
require "tremula/wire/codec"

module Tremula
  module Objects
    # The entry of the log for a call or an expiry. Copies of a slot don't need the class for it, only
    # for what they do once they are the primary.
    #
    #     ["object.apply", OBJECT, [ANSWER, [[KIND, PATH, VALUE, EXPIRES_AT], ...], EXPIRED, MADE_AT]]
    #
    # `EXPIRED` is the path of what was removed because its time was over, or null. `MADE_AT` is only there if the
    # call was made earlier than the entry, which is then what a slot has gone on without at first. What has expired
    # since was still there for the call.
    APPLY = "object.apply"
    # Tells copies which nodes only a class may remove. Its value is a list of patterns.
    GUARD = "object.guard"

    # Something that a call has changed, by its path in the object. The times are absolute.
    struct Change
      enum Kind : UInt8
        Put
        # A number that keeps the expiry it has.
        Assign
        Remove
        Expire
      end

      getter kind : Kind
      getter path : String
      getter value : Value
      getter expires_at : Time?

      def initialize(@kind : Kind, @path : String, @value : Value = nil, @expires_at : Time? = nil)
      end

      def to_value : Value
        [@kind.value.to_i64, @path, @value, @expires_at] of Value
      end

      def self.from_value(raw : Value) : Change
        kind, path, value, expires_at = raw.as(Array(Value))
        new(Kind.from_value(kind.as(Int64).to_u8), path.as(String), value, expires_at.as(Time?))
      end

      # Repeats what the call did, within a transaction.
      def apply(shard : Shard, object : Shard::Path, now : Time) : Nil
        segments = object + Objects.relative(@path)
        case @kind
        in .put?    then shard.put_within(segments, @value, @expires_at, now)
        in .assign? then shard.assign_within(segments, @value.as(Int64), now)
        in .remove? then shard.remove_within(segments, now)
        in .expire? then shard.expire_within(segments, @expires_at, now)
        end
      end

      # As subscribers know it.
      def op : String
        case @kind
        in .put?, .assign? then "set"
        in .remove?        then "del"
        in .expire?        then @expires_at ? "expire" : "persist"
        end
      end
    end

    def self.join(object : String, path : String) : String
      path.empty? ? object : "#{object}.#{path}"
    end

    # The segments of a path within an object.
    def self.relative(path : String) : Shard::Path
      return Shard::Path.new if path.empty?
      path_within(path.to_slice).not_nil!.to_segments
    end

    # Nil for the object itself. Refers to the bytes.
    def self.path_within(path : Bytes) : DottedPath?
      return if path.empty?
      DottedPath.try_parse(path) || raise InvalidPathError.new("#{String.new(path[0, Math.min(path.size, 200)]).inspect} isn't a path of simple keys")
    end

    # Whether a recorded call is about something whose time was over.
    def self.expiry?(request : Wire::Request) : Bool
      !request.value.as(Array(Value))[2].nil?
    end

    # The same, recorded again by another primary.
    def self.late(request : Wire::Request, made_at : Time) : Wire::Request
      parts = request.value.as(Array(Value))
      return request if parts[3]?
      Wire::Request.new(request.op, request.path, [parts[0], parts[1], parts[2], made_at] of Value, request.opts)
    end

    # Yields what was put in the place of something else, or removed.
    def self.replaced_by(request : Wire::Request, & : String ->) : Nil
      object = request.path.not_nil!
      _, changes, expired = request.value.as(Array(Value))
      changes.as(Array(Value)).each { |raw| yield join(object, Change.from_value(raw).path) }
      expired.as(String?).try { |path| yield join(object, path) }
    end

    # Does again what the primary has recorded. Returns the answer.
    def self.apply(engine : Engine, shard : Shard, request : Wire::Request, now : Time) : {Value, Array(Change), String?}
      object = request.path.not_nil!
      answer, raw, expired = request.value.as(Array(Value))
      changes = raw.as(Array(Value)).map { |change| Change.from_value(change) }
      expired = expired.as(String?)
      base = engine.parse_path(object)
      made_at = request.value.as(Array(Value))[3]?.as(Time?) || now
      shard.transaction do
        gone = expired.try { |path| base + relative(path) }
        gone.try { |segments| shard.revive_within(segments) }
        changes.each(&.apply(shard, base, made_at))
        gone.try { |segments| shard.remove_within(segments, made_at) }
        true
      end
      {answer, changes, expired}
    end

    # Brings everything up to date that depends on the data, once the changes are final.
    def self.announce(engine : Engine, broker : SubscriptionBroker?, object : String, changes : Array(Change), expired : String?, now : Time) : Nil
      unless engine.indexes.empty?
        changes.each { |change| engine.maintain_indexes_for(join(object, change.path), now) }
        expired.try { |path| engine.maintain_indexes_for(join(object, path), now) }
      end
      broker.try { |subscribers| publish(subscribers, object, changes, expired) }
    end

    # Tells subscribers.
    def self.publish(broker : SubscriptionBroker, object : String, changes : Array(Change), expired : String?) : Nil
      return if broker.subscription_count == 0
      changes.each { |change| broker.publish_mutation(join(object, change.path), change.op, change.value) }
      expired.try { |path| broker.publish_mutation(join(object, path), "expired") }
    end
  end
end
