require "spec"
require "../src/taskhive"

private alias Envelope = TaskHive::Storage::Envelope
private alias Damaged = TaskHive::Storage::DamagedError

describe TaskHive::Storage::Envelope do
  it "gives back what was put in, and its head alone" do
    wrapped = Envelope.wrap("head and body".to_slice, 1, head: 4)
    Envelope.unwrap("x", wrapped, 1..1).should eq "head and body".to_slice
    Envelope.head?("x", wrapped[0, Envelope::SIZE + 6], 1..1).should eq "head".to_slice
    Envelope.head?("x", wrapped[0, Envelope::SIZE + 3], 1..1).should be_nil
    Envelope.unwrap("x", Envelope.wrap(Bytes.empty, 1), 1..1).should be_empty
  end

  it "seals what was written into a buffer, which can be used again" do
    buffer = Envelope.buffer(1)
    buffer << "head and body"
    2.times do
      Envelope.seal(buffer.to_slice, 1, head: 4).should eq Envelope.wrap("head and body".to_slice, 1, head: 4)
    end
  end

  it "notices every single changed bit, and missing or additional bytes" do
    wrapped = Envelope.wrap("head and body".to_slice, 1, head: 4)
    wrapped.size.times do |i|
      8.times do |bit|
        damaged = wrapped.dup
        damaged[i] ^= 1_u8 << bit
        expect_raises(Damaged, /x in the object store is damaged/) { Envelope.unwrap("x", damaged, 1..1) }
      end
      expect_raises(Damaged) { Envelope.unwrap("x", wrapped[0, i], 1..1) }
    end
    longer = Bytes.new(wrapped.size + 1)
    wrapped.copy_to(longer)
    expect_raises(Damaged) { Envelope.unwrap("x", longer, 1..1) }
  end

  it "says what to do about a format that this version doesn't know" do
    expect_raises(TaskHive::Storage::FormatError, /x in the object store has format 3.*Use a newer version/) do
      Envelope.unwrap("x", Envelope.wrap("data".to_slice, 3), 1..2)
    end
    expect_raises(TaskHive::Storage::FormatError, /only knows 2 to 3.*older version of TaskHive that knows both/) do
      Envelope.unwrap("x", Envelope.wrap("data".to_slice, 1), 2..3)
    end
  end
end

describe TaskHive::Storage::ObjectStorage do
  it "reads something again if it was damaged on the way" do
    memory = ObjectStore::MemoryObjectStore.new
    storage = TaskHive::Storage::ObjectStorage.new(FlakyStore.new(memory, wrong: 1))
    storage.create("a", "data".to_slice)
    storage.get?("a").should eq "data".to_slice
    storage.damaged.should eq 0

    storage = TaskHive::Storage::ObjectStorage.new(FlakyStore.new(memory, wrong: 2))
    expect_raises(Damaged) { storage.get?("a") }
    storage.damaged.should eq 1
    storage.outage.should eq Time::Span.zero
  end
end

describe "Requests to the object store that hang" do
  it "are sent again" do
    store = HangingStore.new(ObjectStore::MemoryObjectStore.new)
    storage = TaskHive::Storage::ObjectStorage.new(store)
    storage.create("a", "1".to_slice).should be_true
    storage.repeated_requests.should eq 0

    store.hang = 1
    started = Time.instant
    storage.get?("a").should eq "1".to_slice
    (Time.instant - started).should be_close(0.3.seconds, 0.2.seconds)
    storage.repeated_requests.should eq 1

    # The first request never gets there.
    store.hang = 1
    storage.create("b", "2".to_slice).should be_true
    # It does, but nobody hears of it.
    store.hang = 1
    store.hang_after = true
    storage.create("c", "3".to_slice).should be_true
    # Somebody else was faster.
    store.hang = 1
    store.hang_after = false
    storage.create("c", "4".to_slice).should be_false
    storage.get?("c").should eq "3".to_slice
  end

  it "can fail once without that being the result" do
    store = HangingStore.new(ObjectStore::MemoryObjectStore.new)
    storage = TaskHive::Storage::ObjectStorage.new(store)
    store.hang = 1
    store.fail = 1
    # The second one fails, and the third works.
    storage.create("a", "1".to_slice).should be_true
    store.fail = 1
    expect_raises(ObjectStore::Error) { storage.create("b", "1".to_slice) }
  end
end

# The first `hang` requests don't return for a long time, and then the next `fail` ones fail.
private class HangingStore
  include ObjectStore

  property hang = 0
  property fail = 0
  # Whether they do something before that.
  property? hang_after = false

  def initialize(@store : ObjectStore::MemoryObjectStore)
  end

  private def pass(& : -> T) : T forall T
    if @hang > 0
      @hang -= 1
      result = yield if hang_after?
      sleep 1.minute
      return result || raise ObjectStore::Error.new("Nobody is there")
    end
    if @fail > 0
      @fail -= 1
      raise ObjectStore::Error.new("This went wrong")
    end
    yield
  end

  def get(path : String) : Bytes
    pass { @store.get(path) }
  end

  def get_if_exists(path : String) : Bytes?
    pass { @store.get_if_exists(path) }
  end

  def put(path : String, data : Bytes) : Nil
    @store.put(path, data)
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    pass { @store.put_if_absent(path, data) }
  end

  def list(prefix : String = "") : Array(String)
    pass { @store.list(prefix) }
  end

  def exists?(path : String) : Bool
    pass { @store.exists?(path) }
  end

  def delete(path : String) : Nil
    @store.delete(path)
  end
end

# Changes a byte of the first `wrong` objects that are read.
private class FlakyStore
  include ObjectStore

  def initialize(@store : ObjectStore::MemoryObjectStore, @wrong : Int32)
  end

  def get(path : String) : Bytes
    get_if_exists(path) || raise ObjectStore::Error.new("There is no #{path}")
  end

  def put(path : String, data : Bytes) : Nil
    @store.put(path, data)
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    @store.put_if_absent(path, data)
  end

  def list(prefix : String = "") : Array(String)
    @store.list(prefix)
  end

  def exists?(path : String) : Bool
    @store.exists?(path)
  end

  def delete(path : String) : Nil
    @store.delete(path)
  end

  def get_if_exists(path : String) : Bytes?
    bytes = @store.get_if_exists(path).try(&.dup) || return nil
    bytes[-1] ^= 1 if @wrong > 0
    @wrong -= 1
    bytes
  end
end
