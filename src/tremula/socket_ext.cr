require "socket"

{% if flag?(:execution_context) %}
  # A socket belongs to the event loop of the threads that last waited for it. While a fiber waits
  # for input there, the standard library refuses to let one on other threads wait until it can
  # write, and raises. That only shows when the buffers of the system are full, so under load.
  #
  # Here, it tries again until it can go on. Nothing has been read or written when that is raised.
  class Socket
    private FIRST_RETRY = 50.microseconds
    private LAST_RETRY  = 2.milliseconds

    private def unbuffered_read(slice : Bytes) : Int32
      shared_between_threads(@read_timeout) { @fd_lock.read { system_read(slice) } }
    end

    private def unbuffered_write(slice : Bytes) : Nil
      until slice.empty?
        slice += shared_between_threads(@write_timeout) { @fd_lock.write { system_write(slice) } }
      end
    end

    private def shared_between_threads(timeout : Time::Span?, & : -> Int32) : Int32
      started = nil
      pause = FIRST_RETRY
      loop do
        begin
          return yield
        rescue ex : RuntimeError
          raise ex unless ex.message.try(&.starts_with?("Can't transfer fd="))
        end
        now = Time.instant
        started ||= now
        raise IO::TimeoutError.new if timeout && now - started > timeout
        sleep pause
        pause = Math.min(pause * 2, LAST_RETRY)
      end
    end
  end
{% end %}
