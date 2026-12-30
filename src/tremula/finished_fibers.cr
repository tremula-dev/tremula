# Lets the garbage collector have what the block of a fiber used, once the fiber has finished.
#
# Up to at least Crystal 1.22, a finished fiber keeps its block, and with it all variables that the block has
# captured. The fiber itself isn't garbage yet, either: each thread has a queue of 256 places for fibers that
# can run, and a place keeps the last fiber that was in it until another one gets there. Uploads run in fibers
# of their own, so hundreds of buffers of up to several megabytes stayed in memory.
class Fiber
  private NOTHING = -> { }

  # Called by each fiber when its block is done.
  def self.inactive(fiber : Fiber)
    previous_def
    fiber.release_block
  end

  protected def release_block : Nil
    @proc = NOTHING
  end
end
