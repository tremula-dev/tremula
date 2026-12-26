require "crypto/subtle"
require "digest/sha256"
require "../errors"
require "../commands/schema"

module TaskHive
  module Security
    enum Permission
      Read
      Write
      Subscribe
      Admin
    end

    struct AclRule
      getter prefix : String
      getter permissions : Set(Permission)

      def initialize(@prefix : String, @permissions : Set(Permission))
      end

      def self.parse(text : String, name : String) : AclRule
        prefix, separator, letters = text.strip.partition('=')
        raise ArgumentError.new("Invalid ACL of #{name}: #{text.inspect} (expected PREFIX=PERMS)") if prefix.empty? || separator.empty?
        permissions = letters.downcase.each_char.map do |letter|
          case letter
          when 'r' then Permission::Read
          when 'w' then Permission::Write
          when 's' then Permission::Subscribe
          when 'a' then Permission::Admin
          else          raise ArgumentError.new("Invalid ACL of #{name}: unknown permission #{letter.inspect} (expected r, w, s, or a)")
          end
        end
        new(prefix, permissions.to_set)
      end

      def matches_path?(path : String?) : Bool
        return true if @prefix == "*" || @prefix == "."
        return false unless path
        return true if path == @prefix
        return true if path.starts_with?("#{@prefix}.")
        return true if path.starts_with?("#{@prefix}[")
        false
      end

      def allows?(perm : Permission, path : String?) : Bool
        return true if @permissions.includes?(Permission::Admin) && matches_path?(path)
        @permissions.includes?(perm) && matches_path?(path)
      end
    end

    struct AuthToken
      # The token itself isn't kept, only its SHA-256, in hex.
      getter digest : String
      getter name : String
      getter rules : Array(AclRule)

      getter? peer : Bool

      def initialize(@digest : String, @name : String, @rules : Array(AclRule), @peer : Bool = false)
      end

      def self.digest(secret : String) : String
        Digest::SHA256.hexdigest(secret)
      end

      # Reads `TOKEN:NAME:PREFIX=rwsa,PREFIX2=r`. Instead of the token, there can be `sha256:` and its hash.
      def self.parse(spec : String) : AuthToken
        hashed = spec.starts_with?("sha256:")
        secret, _, rest = spec.lchop("sha256:").partition(':')
        name, separator, raw_rules = rest.partition(':')
        # What is in an error can get into logs, so it doesn't have the token.
        if secret.empty? || name.empty? || separator.empty?
          raise ArgumentError.new("Invalid ACL (expected TOKEN:NAME:PREFIX=PERMS,...)")
        end
        if hashed
          raise ArgumentError.new("Invalid ACL of #{name}: sha256: needs a hash of 64 hexadecimal digits") unless secret.matches?(/\A[0-9a-fA-F]{64}\z/)
          digest = secret.downcase
        else
          digest = digest(secret)
        end
        new(digest, name, raw_rules.split(',').map { |rule| AclRule.parse(rule, name) })
      end

      def allows?(perm : Permission, path : String?) : Bool
        @rules.any?(&.allows?(perm, path))
      end
    end

    # Prefix-scoped ACL & token authentication manager.
    # Zero overhead when disabled (no tokens configured).
    class AuthManager
      PUBLIC_OPS    = Set{"ping", "hello", "auth"}
      AUTH_ONLY_OPS = Set{"unsubscribe"}

      ADMIN_OPS = Set{
        "flush", "save", "shard.set_depth", "shard.del_depth",
        "index.create", "index.drop",
      }

      # Operations that only nodes of the same cluster may send.
      # "cluster.forward" stands for any request that skips routing.
      PEER_OPS = Set{
        "cluster.scatter", "cluster.write", "cluster.ping", "cluster.prepare", "cluster.accept", "cluster.manifest",
        "cluster.relay", "cluster.forward",
        "replica.append", "replica.load", "replica.salvage",
      }

      SUBSCRIBE_OPS = Set{
        "stream.follow", "watch", "live_query",
      }

      # What the nodes of a cluster authenticate with. Each gives access to everything.
      property peer_secrets : Array(String) = Array(String).new

      @tokens = Hash(String, AuthToken).new
      @enabled = Atomic(Bool).new(false)
      @mutex = Mutex.new

      def enabled? : Bool
        @enabled.get
      end

      def add_token(token : AuthToken) : Nil
        @mutex.synchronize do
          @tokens[token.digest] = token
          @enabled.set(true)
        end
      end

      def add_token(token : String, name : String, rules : Array(AclRule)) : Nil
        add_token(AuthToken.new(AuthToken.digest(token), name, rules))
      end

      # Adds a token from a text (`AuthToken.parse`).
      def add_rule_spec(spec : String) : Nil
        add_token(AuthToken.parse(spec))
      end

      # Puts these tokens in the place of all others.
      def replace(tokens : Array(AuthToken)) : Nil
        table = tokens.to_h { |token| {token.digest, token} }
        raise ArgumentError.new("Two tokens are the same") unless table.size == tokens.size
        @mutex.synchronize do
          @tokens = table
          @enabled.set(!table.empty?)
        end
      end

      def authenticate(secret : String) : AuthToken?
        # All are compared, so that the time doesn't tell anything.
        if @peer_secrets.count { |expected| Crypto::Subtle.constant_time_compare(expected, secret) } > 0
          return AuthToken.new(AuthToken.digest(secret), "peer", [AclRule.new("*", Set{Permission::Admin})], peer: true)
        end
        digest = AuthToken.digest(secret)
        @mutex.synchronize { @tokens[digest]? }
      end

      # Whether the token still exists, with the same permissions. Nodes stay connected if their secret is
      # replaced, because ending their connections would look like a failure.
      def current?(token : AuthToken) : Bool
        token.peer? || @mutex.synchronize { @tokens[token.digest]? } == token
      end

      def authorize!(token : AuthToken?, op : String, path : String?) : Nil
        norm_op = op.downcase
        if PEER_OPS.includes?(norm_op) && !token.try(&.peer?)
          raise ClientError.new("NOPERM", "Only nodes of the cluster may do this")
        end
        return unless enabled?
        return if PUBLIC_OPS.includes?(norm_op)

        unless token
          raise ClientError.new("NOAUTH", "Authentication required")
        end

        return if AUTH_ONLY_OPS.includes?(norm_op)

        perm = required_permission(norm_op)
        unless token.allows?(perm, path)
          raise ClientError.new("NOPERM", "Token '#{token.name}' lacks #{perm.to_s.downcase} permission for #{(path || "*").inspect}")
        end
      end

      def required_permission(op : String) : Permission
        return Permission::Admin if op.starts_with?("cluster.") || op.starts_with?("replica.") || ADMIN_OPS.includes?(op)
        return Permission::Subscribe if SUBSCRIBE_OPS.includes?(op)
        return Permission::Write if Commands::Schema::WRITES.includes?(op)
        Permission::Read
      end
    end
  end
end
