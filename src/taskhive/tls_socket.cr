require "openssl"
require "socket"

lib LibCrypto
  fun bio_s_mem = BIO_s_mem : BioMethod*
  fun bio_read = BIO_read(bio : Bio*, data : UInt8*, size : Int) : Int
  fun bio_write = BIO_write(bio : Bio*, data : UInt8*, size : Int) : Int
  fun bio_ctrl_pending = BIO_ctrl_pending(bio : Bio*) : LibC::SizeT
end

module TaskHive
  # A TLS connection that one fiber can read while others write, on any thread.
  #
  # OpenSSL doesn't allow that for a connection, not even while it waits for the network.
  # This keeps the network out of it: OpenSSL only works on memory, which takes no time
  # and happens under a lock.
  class TLSSocket < IO
    include IO::Buffered

    class Error < IO::Error
    end

    RECORDS     = 65_536
    CLOSE_LIMIT = 1.second

    @incoming : LibCrypto::Bio*
    @outgoing : LibCrypto::Bio*
    # Guards all use of `@ssl`. Never held while waiting.
    @ssl_mutex = Mutex.new
    # Makes records leave in the order they were made.
    @write_mutex = Mutex.new
    @writers = Atomic(Int32).new(0)
    @closed = Atomic(Bool).new(false)

    # Connects as the client. Raises unless the server's certificate is good for `hostname`.
    def self.client(socket : ::Socket, context : OpenSSL::SSL::Context::Client, hostname : String) : TLSSocket
      open(socket, context) do |ssl|
        LibSSL.ssl_ctrl(ssl, LibSSL::SSLCtrl::SET_TLSEXT_HOSTNAME, LibSSL::TLSExt::NAMETYPE_host_name, hostname.to_unsafe.as(Void*))
        param = LibSSL.ssl_get0_param(ssl)
        valid = if ::Socket::IPAddress.valid?(hostname)
                  LibCrypto.x509_verify_param_set1_ip_asc(param, hostname)
                else
                  LibCrypto.x509_verify_param_set1_host(param, hostname, 0)
                end
        raise Error.new("Can't verify certificates for #{hostname.inspect}") unless valid == 1
        -> { LibSSL.ssl_connect(ssl) }
      end
    end

    # Accepts a client.
    def self.server(socket : ::Socket, context : OpenSSL::SSL::Context::Server) : TLSSocket
      open(socket, context) { |ssl| -> { LibSSL.ssl_accept(ssl) } }
    end

    private def self.open(socket, context, & : LibSSL::SSL -> (-> Int32)) : TLSSocket
      ssl = LibSSL.ssl_new(context)
      raise Error.new("Can't create a TLS connection") unless ssl
      tls = new(socket, ssl, context)
      begin
        tls.handshake(yield ssl)
      rescue ex
        socket.close rescue nil
        raise ex
      end
      tls
    end

    protected def initialize(@socket : ::Socket, @ssl : LibSSL::SSL, @context : OpenSSL::SSL::Context)
      # These belong to `@ssl` from here on.
      @incoming = LibCrypto.BIO_new(LibCrypto.bio_s_mem)
      @outgoing = LibCrypto.BIO_new(LibCrypto.bio_s_mem)
      LibSSL.ssl_set_bio(@ssl, @incoming, @outgoing)
      # Records are written as a whole.
      @socket.sync = true
      @records = Bytes.new(RECORDS)
    end

    def finalize
      LibSSL.ssl_free(@ssl)
    end

    protected def handshake(step : -> Int32) : Nil
      until attempt("handshake", &step)
        raise Error.new("The connection was closed during the TLS handshake") unless receive
      end
      send_pending
    rescue ex
      # Tells the other side what is wrong.
      send_pending rescue nil
      raise ex
    end

    def unbuffered_read(slice : Bytes) : Int32
      return 0 if slice.empty?
      loop do
        ended = false
        count = attempt("read") do
          result = LibSSL.ssl_read(@ssl, slice, Math.min(slice.size, Int32::MAX))
          ended = result <= 0 && LibSSL.ssl_get_error(@ssl, result).zero_return?
          ended ? 1 : result
        end
        return 0 if ended
        return count if count
        return 0 unless receive
      end
    end

    def unbuffered_write(slice : Bytes) : Nil
      raise IO::Error.new("Closed stream") if closed?
      @writers.add(1)
      begin
        @write_mutex.synchronize do
          until slice.empty?
            part = slice[0, Math.min(slice.size, RECORDS)]
            raise Error.new("TLS write failed") unless attempt("write") { LibSSL.ssl_write(@ssl, part, part.size) }
            send_records
            slice += part.size
          end
        end
      ensure
        @writers.sub(1)
      end
    end

    def unbuffered_flush : Nil
    end

    def unbuffered_rewind : Nil
      raise IO::Error.new("Can't rewind a connection")
    end

    def closed? : Bool
      @closed.get
    end

    # Never waits for the other side, nor for a fiber that is writing. What was written
    # without `flush` is lost.
    def close : Nil
      return if @closed.swap(true)
      if @writers.get == 0
        @socket.write_timeout = CLOSE_LIMIT
        @ssl_mutex.synchronize { LibSSL.ssl_shutdown(@ssl); clear_errors }
        send_pending rescue nil
      end
    ensure
      @socket.close
    end

    def unbuffered_close : Nil
      close
    end

    # Returns nil if OpenSSL needs more from the other side first.
    private def attempt(action : String, & : -> Int32) : Int32?
      @ssl_mutex.synchronize do
        clear_errors
        result = yield
        next result if result > 0
        next nil if LibSSL.ssl_get_error(@ssl, result).want_read?
        raise Error.new("TLS #{action} failed: #{OpenSSL::SSL::Error.new(@ssl, result).message}")
      end
    ensure
      # A read may have to be answered, too.
      send_pending unless action == "write"
    end

    # The error queue belongs to the thread, and may have something from another connection.
    private def clear_errors : Nil
      while LibCrypto.err_get_error != 0
      end
    end

    # Returns false once the other side has closed the connection.
    private def receive : Bool
      count = @socket.read(@records)
      return false if count == 0
      @ssl_mutex.synchronize { LibCrypto.bio_write(@incoming, @records, count) }
      true
    end

    private def send_pending : Nil
      return if @ssl_mutex.synchronize { LibCrypto.bio_ctrl_pending(@outgoing) } == 0
      @write_mutex.synchronize { send_records }
    end

    # Must be called with `@write_mutex` held.
    private def send_records : Nil
      records = @ssl_mutex.synchronize do
        size = LibCrypto.bio_ctrl_pending(@outgoing).to_i32
        next Bytes.empty if size == 0
        bytes = Bytes.new(size)
        LibCrypto.bio_read(@outgoing, bytes, size)
        bytes
      end
      @socket.write(records) unless records.empty?
    end
  end
end
