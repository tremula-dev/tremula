require "./manifest"

module TaskHive
  module Cluster
    # Orders the attempts to get a manifest accepted.
    record Ballot, round : Int64, node : String do
      include Comparable(Ballot)

      ZERO = Ballot.new(0_i64, "")

      def <=>(other : Ballot) : Int32
        {@round, @node} <=> {other.round, other.node}
      end

      def to_value : Value
        [@round, @node] of Value
      end

      def self.from_value(value : Value) : Ballot
        round, node = value.as(Array(Value))
        new(round.as(Int64), node.as(String))
      end
    end

    # One node's vote about the next manifest. This is the acceptor of single-decree Paxos,
    # with one instance for each epoch.
    #
    # Nothing here is written down. A node that restarts has a new id, so it isn't a voter
    # any more, and can't contradict what it voted for before.
    class Vote
      record Accepted, ballot : Ballot, manifest : Manifest

      # The epoch that this is about.
      getter epoch = 0_i64
      getter promised : Ballot = Ballot::ZERO
      getter accepted : Accepted?
      # Whether the object store decides, because too few voters are left.
      getter? sealed = false
      # Nodes that others may take over from once this is decided.
      getter shunned = Set(String).new

      # Forgets about earlier epochs.
      def turn_to(epoch : Int64) : Nil
        return unless epoch > @epoch
        @epoch = epoch
        @promised = Ballot::ZERO
        @accepted = nil
        @sealed = false
        @shunned = Set(String).new
      end

      # Promises not to accept anything from earlier ballots.
      def prepare(ballot : Ballot, seal : Bool = false) : Bool
        return false if ballot < @promised
        @promised = ballot
        @sealed = true if seal
        true
      end

      # Leaves the decision to the object store, whoever asks.
      def withdraw : Nil
        @sealed = true
      end

      def accept(ballot : Ballot, manifest : Manifest) : Bool
        return false if @sealed || ballot < @promised
        @promised = ballot
        @accepted = Accepted.new(ballot, manifest)
        true
      end

      def shun(nodes : Enumerable(String)) : Nil
        @shunned.concat(nodes)
      end
    end
  end
end
