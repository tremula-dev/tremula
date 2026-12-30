require "sync"
require "digest/sha256"
require "openssl"
require "./config"
require "./security/auth"
require "./server"

module Tremula
  # What a server reads from files that can be replaced while it runs: tokens, certificates, and the secret
  # that nodes share.
  #
  # Files are read again after SIGHUP, and when they have changed. If there is a mistake in the new ones, the
  # server goes on with what it has.
  class Secrets
    Log = ::Log.for(self)

    # In a `peer-secret-file`: the secret that the cluster keeps in the object store.
    IN_STORE = "@store"

    # When what is in use was read, and whether what has come since is wrong.
    getter loaded_at : Time = Time.utc
    getter? failing = false

    getter auth = Security::AuthManager.new
    getter tls_context : OpenSSL::SSL::Context::Server?
    getter peer_tls : Bool | OpenSSL::SSL::Context::Client = false
    # Nil to use the one from the object store.
    getter peer_secrets : Array(String)?

    @fingerprint : String
    @mutex = Sync::Mutex.new
    @problem : String?

    # Raises if anything is wrong.
    def initialize(@config : Config)
      raise ArgumentError.new("Both --tls-cert and --tls-key are required for TLS") if @config.tls_cert.nil? != @config.tls_key.nil?
      @fingerprint = fingerprint
      load
    end

    private def files : Array(String)
      [@config.acl_file, @config.tls_cert, @config.tls_key, @config.peer_tls_ca, @config.peer_secret_file].compact
    end

    private def fingerprint : String
      Digest::SHA256.hexdigest do |digest|
        files.each { |file| digest << Digest::SHA256.digest(File.read(file)) }
      end
    end

    # Nothing changes unless all of it is right.
    private def load : Nil
      tokens = @config.acls.map { |spec| Security::AuthToken.parse(spec) }
      @config.acl_file.try do |file|
        found = Secrets.lines(file).map { |spec| Security::AuthToken.parse(spec) }
        raise ArgumentError.new("There are no tokens in #{file}") if found.empty?
        tokens.concat(found)
      end
      secrets = @config.peer_secret_file.try do |file|
        Secrets.lines(file).tap do |list|
          raise ArgumentError.new("There is no secret in #{file}") if list.empty?
          raise ArgumentError.new("The secrets in #{file} need at least 16 characters") if list.any? { |secret| secret != IN_STORE && secret.size < 16 }
        end
      end
      server_context = load_certificate
      client_context = load_authority

      @auth.replace(tokens)
      @peer_secrets = secrets
      @tls_context = server_context
      @peer_tls = client_context
      @loaded_at = Time.utc
    end

    # The lines of a file, without comments and empty ones.
    def self.lines(file : String) : Array(String)
      File.read_lines(file).map(&.strip).reject { |line| line.empty? || line.starts_with?('#') }
    end

    private def load_certificate : OpenSSL::SSL::Context::Server?
      cert = @config.tls_cert || return nil
      key = @config.tls_key || return nil
      context = OpenSSL::SSL::Context::Server.new
      context.certificate_chain = cert
      context.private_key = key
      context
    end

    private def load_authority : Bool | OpenSSL::SSL::Context::Client
      ca = @config.peer_tls_ca || return @config.peer_tls
      context = OpenSSL::SSL::Context::Client.new
      context.ca_certificates = ca
      context
    end

    # Reads the files again if they have changed, or anyway with `force`. Returns whether they were.
    def reload(server : Server, force : Bool = false) : Bool
      @mutex.synchronize do
        begin
          current = fingerprint
          return false if current == @fingerprint && !force && !@failing
          load
          @fingerprint = current
        rescue ex : ArgumentError | File::Error | OpenSSL::Error
          @failing = true
          Log.error { "Can't use the new tokens and certificates, so the former ones stay: #{ex.message}" } unless ex.message == @problem
          @problem = ex.message
          return false
        end
        @failing = false
        @problem = nil
        server.use(self)
        Log.info { "Tokens and certificates were read again" }
        true
      end
    end

    # Looks for changes until the server is closed.
    def watch(server : Server, interval : Time::Span = 10.seconds) : Nil
      return if files.empty?
      spawn do
        until server.closed?
          sleep interval
          begin
            reload(server)
          rescue ex
            Log.error { "Watching secrets: #{ex.message}" } unless server.closed?
          end
        end
      end
    end
  end
end
