require "crypto/subtle"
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
      getter token : String
      getter name : String
      getter rules : Array(AclRule)

      getter? peer : Bool

      def initialize(@token : String, @name : String, @rules : Array(AclRule), @peer : Bool = false)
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

      # What the nodes of a cluster authenticate with. It gives access to everything.
      property peer_secret : String? = nil

      @tokens = Hash(String, AuthToken).new
      @enabled = Atomic(Bool).new(false)
      @mutex = Mutex.new

      def enabled? : Bool
        @enabled.get
      end

      def add_token(token : AuthToken) : Nil
        @mutex.synchronize do
          @tokens[token.token] = token
          @enabled.set(true)
        end
      end

      def add_token(token : String, name : String, rules : Array(AclRule)) : Nil
        add_token(AuthToken.new(token, name, rules))
      end

      # Parses compact CLI rule format: "token_secret:name:prefix=rwsa,prefix2=r"
      def add_rule_spec(spec : String) : Nil
        parts = spec.split(":", 3)
        raise ArgumentError.new("Invalid ACL spec '#{spec}' (expected TOKEN:NAME:PREFIX=PERMS,...)") unless parts.size == 3
        secret, name, raw_rules = parts
        rules = raw_rules.split(",").map do |r|
          rp = r.split("=", 2)
          raise ArgumentError.new("Invalid ACL rule '#{r}' (expected PREFIX=PERMS)") unless rp.size == 2
          prefix, perm_str = rp
          perms = Set(Permission).new
          perm_str.downcase.each_char do |ch|
            case ch
            when 'r' then perms << Permission::Read
            when 'w' then perms << Permission::Write
            when 's' then perms << Permission::Subscribe
            when 'a' then perms << Permission::Admin
            else          raise ArgumentError.new("Unknown ACL permission char '#{ch}' (expected r|w|s|a)")
            end
          end
          AclRule.new(prefix, perms)
        end
        add_token(secret, name, rules)
      end

      def authenticate(secret : String) : AuthToken?
        if (expected = @peer_secret) && Crypto::Subtle.constant_time_compare(expected, secret)
          return AuthToken.new(secret, "peer", [AclRule.new("*", Set{Permission::Admin})], peer: true)
        end
        @mutex.synchronize { @tokens[secret]? }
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
