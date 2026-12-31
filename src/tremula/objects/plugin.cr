require "tremula/types"
require "../storage/envelope"

module Tremula
  module Objects
    # What is attached to the objects at a pattern, as all nodes of a cluster know it
    # (`Cluster::Manifest#plugins`), whether they have it or not.
    #
    # `component` and `settings` are SHA-256 hashes in hex, so it is certain what is meant. What is part of
    # Tremula has no component, and what gets no settings has none.
    record Plugin,
      pattern : String,
      name : String,
      component : String? = nil,
      settings : String? = nil,
      # What it is there for: names of `INTERFACES`.
      interfaces : Array(String) = Array(String).new,
      # Whether it only counts and logs what it would refuse.
      report : Bool = false,
      # How much one call may do. See `Limits`.
      instructions : Int64 = 0_i64,
      time_ms : Int64 = 0_i64,
      isolated : Bool = false do
      INTERFACES = {"object", "expiry", "change-gate", "access-gate"}
      FIELDS     = {"pattern", "name", "component", "settings", "interfaces", "mode", "instructions", "time_ms", "isolated"}

      # There can only be one with this pattern and name.
      def key : {String, String}
        {@pattern, @name}
      end

      def checks? : Bool
        @interfaces.includes?("change-gate")
      end

      def authorizes? : Bool
        @interfaces.includes?("access-gate")
      end

      # Whether objects must not be used without it.
      def required? : Bool
        !@report && (checks? || authorizes?)
      end

      def to_value : Value
        Hash(String, Value){
          "pattern"      => @pattern,
          "name"         => @name,
          "component"    => @component,
          "settings"     => @settings,
          "interfaces"   => @interfaces.map(&.as(Value)),
          "mode"         => @report ? "report" : "enforce",
          "instructions" => @instructions,
          "time_ms"      => @time_ms,
          "isolated"     => @isolated,
        }
      end

      # Raises if there is anything that this version doesn't know, because it could be what matters.
      def self.from_value(value : Value) : Plugin
        map = value.as(Hash(String, Value))
        interfaces = map["interfaces"].as(Array(Value)).map(&.as(String))
        mode = map["mode"].as(String)
        unknown = map.keys.reject { |key| FIELDS.includes?(key) }
        unknown.concat(interfaces.reject { |name| INTERFACES.includes?(name) })
        unknown << mode unless mode.in?("enforce", "report")
        Storage::Format.unknown!("Plugin #{map["name"]} of #{map["pattern"]}", unknown)
        new(
          map["pattern"].as(String), map["name"].as(String), map["component"].as(String?), map["settings"].as(String?), interfaces, mode == "report",
          map["instructions"].as(Int64), map["time_ms"].as(Int64), map["isolated"].as(Bool)
        )
      end
    end
  end
end
