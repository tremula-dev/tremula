module TaskHive
  module Security
    # How many requests each client may make. All connections with the same token share one allowance, and
    # without tokens all from the same address.
    #
    # A client that wants more isn't rejected. It has to wait, because nothing is read from it until then.
    class RateLimiter
      # Larger requests count as several of this size.
      UNIT = 16 * 1024
      # A client that was quiet can make up for this much time at once.
      BURST = 1.second

      class Allowance
        # When everything that was taken so far would be used up at the regular rate.
        @spent_at = Time.instant - BURST
        @mutex = Mutex.new

        def initialize(@interval : Time::Span)
        end

        # Takes what a request of this size counts, and returns how long it has to wait.
        def take(bytes : Int, now : Time::Instant = Time.instant) : Time::Span
          @mutex.synchronize do
            @spent_at = Math.max(@spent_at, now - BURST) + @interval * (1 + bytes // UNIT)
            Math.max(@spent_at - now, Time::Span.zero)
          end
        end

        def idle?(now : Time::Instant) : Bool
          @mutex.synchronize { now - @spent_at > BURST }
        end
      end

      @allowances = Hash(String, Allowance).new
      @mutex = Mutex.new

      def initialize(per_second : Int32)
        @interval = (1.0 / per_second).seconds
      end

      # The allowance of a client. `key` identifies it.
      def for(key : String) : Allowance
        @mutex.synchronize do
          now = Time.instant
          @allowances.reject! { |_, allowance| allowance.idle?(now) } if @allowances.size >= 10_000
          @allowances[key] ||= Allowance.new(@interval)
        end
      end
    end
  end
end
