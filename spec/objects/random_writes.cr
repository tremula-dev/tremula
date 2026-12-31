require "../../src/tremula-server"

# Makes a request for any operation that writes, from the table that the server checks requests with.
# An operation that is new there gets here by itself, or makes the specs fail that use this.
class RandomWrites
  alias Schema = Tremula::Commands::Schema

  # Everything that can be in a batch.
  OPS = Schema::WRITES.select { |name| Schema::OPS[name].batchable }.to_a
  # What a path has to have, so that an operation can change it.
  KINDS = {
    "list" => {"list.push", "list.pop"}, "set" => {"set.add", "set.rem"},
    "stream" => {"stream.add", "stream.trim", "stream.group.create", "stream.group.read", "stream.group.ack"},
    "zset" => {"zset.add", "zset.incr", "zset.rem", "zset.pop_min", "zset.pop_max"},
    "bloom" => {"bloom.add"}, "hll" => {"hll.add", "hll.merge"}, "ts" => {"ts.add"}, "bits" => {"bit.set", "bit.op"},
    "lease" => {"lease.acquire", "lease.renew", "lease.release"}, "n" => {"incr", "decr", "incr_float"}, "flag" => {"toggle"},
  }

  def initialize(@random : Random)
  end

  # The name of a child that `op` is for.
  def self.child(op : String) : String?
    KINDS.each { |name, ops| return name if ops.includes?(op) }
  end

  def value : Tremula::Value
    case @random.rand(8)
    when 0 then @random.rand(5).to_i64
    when 1 then "x" * @random.rand(40)
    when 2 then any({"a" => 1, "b" => {"c" => "text"}})
    when 3 then any([1, "two", {"three" => 3}])
    when 4 then Bytes[1, 2, 3]
    when 5 then @random.next_bool
    when 6 then 1.5
    else        any({"list" => [1], "n" => 1})
    end
  end

  private def any(value) : Tremula::Value
    Tremula::ValueHelpers.coerce(value)
  end

  # Where not every integer has a float any more, and where integers end.
  LARGE = [2_i64 ** 53, -(2_i64 ** 53), Int64::MAX - 1, Int64::MIN + 1]

  private def large_number : Tremula::Value
    number = LARGE.sample(@random) + @random.rand(-1..1)
    @random.next_bool ? number : number.to_f64
  end

  # The same as one of the others with another offset, or as the text that this has.
  private def time : Tremula::Value
    time = Time.utc(2030, 1, 1, @random.rand(3), nanosecond: @random.rand(2) * 500_000_000)
    case @random.rand(3)
    when 0 then time
    when 1 then time.in(Time::Location.fixed(@random.rand(-2..2) * 3600))
    else        time.to_s
    end
  end

  # Some are equal without being the same, or nearly equal.
  private def member : Tremula::Value
    number = @random.rand(6)
    case @random.rand(12)
    when 8, 9 then large_number
    when 10   then time
    when 11   then any([@random.next_bool ? large_number : time])
    when 0..3 then "m#{number}"
    when 4    then number.to_i64
    when 5    then number.to_f64
    when 6    then any([@random.next_bool ? number.to_i64 : number.to_f64])
    else           any(@random.next_bool ? {"a" => number, "b" => 1} : {"b" => 1.0, "a" => number})
    end
  end

  # `fence` and `id` are for operations that continue something.
  def request(op : String, path : String, fence : Int64 = 0_i64, id : String = "1-0") : Tremula::Wire::Request
    value : Tremula::Value = nil
    opts = Hash(String, Tremula::Value).new
    case op
    when "set"
      value = value()
      opts["ttl_ms"] = @random.rand(1..100).to_i64 if @random.rand(4) == 0
      opts["idle_ttl_ms"] = @random.rand(1..100).to_i64 if @random.rand(6) == 0
      opts["keep_ttl"] = true if @random.rand(6) == 0
      opts["nx"] = true if @random.rand(8) == 0
    when "merge"
      value = value()
      opts["ttl_ms"] = @random.rand(1..100).to_i64 if @random.rand(6) == 0
    when "del", "persist", "touch", "toggle", "list.pop"
    when "incr", "decr" then value = @random.rand(9).to_i64
    when "incr_float"   then value = 0.5
    when "expire"
      opts[@random.next_bool ? "ttl_ms" : "idle_ttl_ms"] = @random.rand(1..100).to_i64
    when "lease.acquire"
      value = "me"
      opts["ttl_ms"] = 50_i64
    when "lease.renew"
      value = fence
      opts["ttl_ms"] = 80_i64
    when "lease.release"                                                       then value = fence
    when "list.push", "set.add", "set.rem", "bloom.add", "hll.add", "zset.rem" then value = any(Array.new(@random.rand(1..3)) { member })
    when "zset.add"                                                            then value = any(Array.new(@random.rand(1..3)) { [member, @random.rand(5).to_i64] })
    when "zset.incr"
      value = member
      opts["delta"] = 1.5
    when "zset.pop_min", "zset.pop_max" then opts["count"] = @random.rand(1..3).to_i64
    when "stream.add"
      value = value()
      opts["max_len"] = @random.rand(4).to_i64 if @random.rand(3) == 0
    when "stream.trim" then opts["max_len"] = @random.rand(3).to_i64
    when "stream.group.create"
      opts["group"] = "g#{@random.rand(3)}"
      opts["start"] = "0"
    when "stream.group.read"
      opts["group"] = "g#{@random.rand(3)}"
      opts["consumer"] = "c"
    when "stream.group.ack"
      value = any([id])
      opts["group"] = "g#{@random.rand(3)}"
    when "hll.merge" then opts["sources"] = any([path])
    when "ts.add"
      value = 1.5
      opts["timestamp_ms"] = @random.rand(20).to_i64
      opts["max_len"] = @random.rand(1..5).to_i64 if @random.rand(3) == 0
    when "bit.set"
      value = @random.rand(2).to_i64
      opts["offset"] = @random.rand(30).to_i64
    when "bit.op"
      opts["op"] = "not"
      opts["sources"] = any([path])
    else
      raise "There is no example of #{op}. Add one, so that the specs about gates cover it"
    end
    opts["left"] = true if op.starts_with?("list.") && @random.next_bool
    Tremula::Wire::Request.new(op, path, value, opts.empty? ? nil : opts).tap { |request| Schema.validate!(request) }
  end
end
