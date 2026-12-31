require "../../src/tremula-server"
require "./exact"

# A copy of the only slot of an engine, without a node around it.
class SlotCopy
  alias Request = Tremula::Wire::Request
  alias WriteId = Tremula::Cluster::WriteId
  alias Classes = Tremula::Objects::Classes

  def self.map(**pairs) : Hash(String, Tremula::Value)
    hash = Hash(String, Tremula::Value).new
    pairs.each { |key, value| hash[key.to_s] = value.as(Tremula::Value) }
    hash
  end

  # The same for one of several kinds of pairs.
  def self.options(pairs : NamedTuple) : Hash(String, Tremula::Value)
    hash = Hash(String, Tremula::Value).new
    pairs.each { |key, value| hash[key.to_s] = value.as(Tremula::Value) }
    hash
  end

  def self.options(pairs : Nil) : Nil
  end

  # The application itself, or `user` of it.
  def self.caller(token : String?, user) : Request::Caller
    user.nil? ? Request::Caller.application(token) : Request::Caller.user(Tremula::ValueHelpers.coerce(user), token)
  end

  getter slot : Tremula::Cluster::Slot
  getter engine : Tremula::Engine
  getter broker = Tremula::SubscriptionBroker.new
  getter lost = Array(Tremula::Cluster::LostWrites).new
  property now : Time = Time.utc(2030, 1, 1)
  # On whose behalf requests are sent that don't say it. Without, they are from the application itself.
  property user : String? = nil

  def initialize(classes : Classes, eviction = Tremula::EvictionPolicy::NoEviction)
    @engine = Tremula::Engine.new(shard_count: 1, eviction_policy: eviction, max_memory_bytes: eviction.no_eviction? ? 0_i64 : 1_i64 << 30)
    dispatcher = Tremula::Commands::Dispatcher.new(@engine, @broker)
    @slot = Tremula::Cluster::Slot.new(@engine.shards[0], dispatcher, Tremula::Cluster::LogBudget.new, -> { true })
    @own = classes
    self.plugins = classes.plugins
    @slot.on_lost = ->(writes : Tremula::Cluster::LostWrites) { @lost << writes; nil }
  end

  def lead(term : Int64 = 1_i64, from : SlotCopy? = nil, count : Int64 = Int64::MAX) : self
    @slot.start_loading(term)
    @slot.finish_loading(term) do
      from.try(&.slot.log.after(0_i64).not_nil!.each { |entry| @slot.repeat(entry) if entry.seq <= count })
      @slot.log.last_seq
    end
    @slot.replicas(Array(String).new, Array(String).new)
    if from
      @now = from.now
      # The cluster says what is attached, and not this node, unless nothing was until now.
      self.plugins = from.plugins unless from.plugins.empty?
    end
    self
  end

  # What this node has loaded, whether it is attached or not.
  getter own : Classes
  getter plugins = Array(Tremula::Objects::Plugin).new

  # What the manifest of the cluster has.
  def plugins=(@plugins : Array(Tremula::Objects::Plugin)) : Array(Tremula::Objects::Plugin)
    @slot.classes = @own.arrange(@plugins)
    @plugins
  end

  # Attaches these instead, as if they had been loaded.
  def attach(@own : Classes) : self
    self.plugins = @own.plugins
    self
  end

  def try(op : String, path : String? = nil, value : Tremula::Value = nil, opts = nil, id : WriteId? = nil, by : String? = nil, as user = nil) : Tremula::Commands::Response
    send(Request.new(op, path, value, SlotCopy.options(opts)).by(SlotCopy.caller(by, user.nil? ? @user : user)), id)
  end

  def caller : Request::Caller
    SlotCopy.caller(nil, @user)
  end

  # A request says itself who it is from.
  def send(request : Request, id : WriteId? = nil) : Tremula::Commands::Response
    @slot.write(request, @now, id).response
  end

  # The code of the error, or nil.
  def refused(op : String, path : String? = nil, value : Tremula::Value = nil, opts = nil, by : String? = nil, as user = nil) : String?
    try(op, path, value, opts, by: by, as: user).as?(Tremula::ClientError).try(&.code)
  end

  def read(op : String, path : String? = nil, value : Tremula::Value = nil, opts = nil, by : String? = nil, as user = nil) : Tremula::Commands::Response
    request = Request.new(op, path, value, SlotCopy.options(opts)).by(SlotCopy.caller(by, user.nil? ? @user : user))
    @slot.read(request, @now, Tremula::Cluster::Consistency::Outdated, 0_i64).response
  end

  def write(op : String, path : String? = nil, value : Tremula::Value = nil, opts = nil, id : WriteId? = nil, by : String? = nil, as user = nil) : Tremula::Value
    result = try(op, path, value, opts, id, by, as: user)
    raise result if result.is_a?(Tremula::ClientError)
    result
  end

  def call(method : String, **arguments) : Tremula::Value
    write("call", method, SlotCopy.map(**arguments))
  end

  def refusal(method : String, **arguments) : String
    try("call", method, SlotCopy.map(**arguments)).as(Tremula::ClientError).message.not_nil!
  end

  def get(path : String) : Tremula::Value
    @engine.get(path, @now)
  end

  def sweep(max : Int32 = 500) : Bool
    @slot.sweep(@now, max) { }
  end

  def after(span : Time::Span) : self
    @now += span
    self
  end

  # Everything there is, including versions and expiries, but not when that was. A write that fails
  # moves the clock, too.
  def state : Tremula::Value
    version, _, tree = @slot.shard.dump.as(Array(Tremula::Value))
    [version, Exact.of(tree)] of Tremula::Value
  end

  # The members of all sets, as clients get them, so with times in UTC, and in their order.
  private def in_order(slot : Tremula::Cluster::Slot) : Hash(String, String)
    found = Hash(String, String).new
    tree = slot.shard.dump.as(Array(Tremula::Value))[2]
    find_sets(tree, "", found)
    found
  end

  private def find_sets(value : Tremula::Value, path : String, found : Hash(String, String)) : Nil
    case value
    when Set(Tremula::Value)          then found[path] = String.build { |io| value.each { |member| io << Tremula::Wire::Codec.encode_value(member).hexstring << ',' } }
    when Array(Tremula::Value)        then value.each_with_index { |item, i| find_sets(item, "#{path}.#{i}", found) }
    when Hash(String, Tremula::Value) then value.each { |key, item| find_sets(item, "#{path}.#{key}", found) }
    end
  end

  def last_seq : Int64
    @slot.log.last_seq
  end

  # Others that have been told the same, in all ways that there are.
  def check_copies : Nil
    replica = SlotCopy.new(Classes::NONE)
    @slot.log.after(0_i64).not_nil!.each { |entry| replica.slot.repeat(entry) }
    replica.state.should eq state
    in_order(replica.slot).should eq in_order(@slot)
    replica.slot.shard.used_bytes.should eq @slot.shard.used_bytes

    loaded, streamed = SlotCopy.new(@slot.classes), SlotCopy.new(@slot.classes)
    whole = @slot.dump[0]
    loaded.slot.load(whole) { Array(String).new }
    io = IO::Memory.new
    @slot.dump_cbor(io)
    io.to_slice.should eq Tremula::Wire::Codec.encode_value(whole)
    streamed.slot.load_cbor(io.to_slice) { Array(String).new }
    {loaded, streamed}.each do |copy|
      Exact.of(copy.slot.dump[0]).should eq Exact.of(whole)
      in_order(copy.slot).should eq in_order(@slot)
      copy.slot.shard.used_bytes.should eq @slot.shard.used_bytes
    end
  end
end
