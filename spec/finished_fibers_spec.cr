require "spec"
require "weak_ref"
require "wait_group"
require "../src/tremula-server"

private class Buffer
  @bytes = Bytes.new(100_000)

  def size : Int32
    @bytes.size
  end
end

# Uses a buffer in each of `count` fibers, and returns weak references to these buffers once the fibers are done.
@[NoInline]
private def use_buffers(count : Int32) : Array(WeakRef(Buffer))
  done = WaitGroup.new(count)
  references = Array.new(count) do
    buffer = Buffer.new
    Tremula::Cluster::Background.start do
      buffer.size
    ensure
      done.done
    end
    WeakRef.new(buffer)
  end
  done.wait
  references
end

describe Fiber do
  it "doesn't keep what its block used once it has finished" do
    references = use_buffers(200)
    # The last ones may still be finishing.
    sleep 50.milliseconds
    3.times { GC.collect }
    # The garbage collector may take something else for a reference to one of them.
    references.count(&.value).should be <= 10
  end
end
