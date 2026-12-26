require "http/client"
require "./cluster_helper"

private def http(port : Int32, path : String) : HTTP::Client::Response
  HTTP::Client.get("http://127.0.0.1:#{port}#{path}")
end

private def free_port : Int32
  server = TCPServer.new("127.0.0.1", 0)
  server.local_address.port.tap { server.close }
end

describe "Slow subscribers" do
  it "lose events instead of blocking publishers" do
    broker = TaskHive::SubscriptionBroker.new
    gate = Channel(Nil).new
    sub_id = broker.subscribe_watch("sessions", 1_u64, queue_capacity: 2) { |_| gate.receive? }
    20.times { |i| broker.publish_mutation("sessions.s1.v", "set", i.to_i64) }
    broker.dropped_events.should be > 0
    gate.close
    broker.unsubscribe(sub_id)
  end
end

describe TaskHive::AdminHttpServer do
  it "reports health, readiness, and metrics of a node" do
    with_cluster(2) do |cluster|
      port = free_port
      admin = TaskHive::AdminHttpServer.new(cluster.servers[0], port: port)
      spawn admin.start
      begin
        cluster.client(cluster.servers[0]).set("k", 1_i64, consistency: "replicated")
        http(port, "/healthz").body.should contain(%("status":"ok"))
        ready = http(port, "/readyz")
        {ready.status_code, ready.body.includes?(%("status":"ready"))}.should eq({200, true})
        metrics = http(port, "/metrics").body
        metrics.should contain("taskhive_commands_total")
        metrics.should contain("taskhive_cluster_nodes 2")
        # Every line is well-formed, and nothing is there twice.
        samples = metrics.lines.reject(&.starts_with?('#'))
        samples.each(&.should(match(/\Ataskhive_[a-z_]+(\{([a-z]+="[^"]*",?)+\})? [-0-9.e+]+\z/)))
        names = samples.map(&.rpartition(' ')[0])
        names.uniq.size.should eq names.size
        types = metrics.lines.select(&.starts_with?("# TYPE")).map(&.split[2])
        types.uniq.size.should eq metrics.lines.count(&.starts_with?("# HELP"))
        http(port, "/other").status_code.should eq 404

        cluster.servers[0].close
        http(port, "/readyz").status_code.should eq 503
      ensure
        admin.close
      end
    end
  end

  it "isn't ready before the slots are loaded" do
    with_cluster do |cluster|
      server = TaskHive::Server.new(
        port: 0, storage: TaskHive::Storage::ObjectStorage.new(cluster.store), settings: cluster.settings, workers: 1
      )
      port = free_port
      admin = TaskHive::AdminHttpServer.new(server, port: port)
      spawn admin.start
      begin
        http(port, "/readyz").status_code.should eq 503
        spawn server.start
        eventually { http(port, "/readyz").status_code == 200 }
      ensure
        admin.close
        server.abort
      end
    end
  end
end

describe "Metrics" do
  it "tell about failures of nodes and of the object store" do
    cluster = TestCluster.new { |settings| settings.store_timeout = 200.milliseconds }
    port = free_port
    admin : TaskHive::AdminHttpServer? = nil
    begin
      3.times { cluster.add }
      cluster.settle
      admin = http_server = TaskHive::AdminHttpServer.new(cluster.servers[0], port: port)
      spawn http_server.start
      value = ->(name : String) do
        line = http(port, "/metrics").body.lines.find(&.starts_with?("taskhive_#{name} "))
        line.try(&.split.last.to_f) || 0.0
      end
      client = cluster.client(cluster.servers[0])
      40.times { client.set("k", 1_i64, consistency: "durable") }
      value.call("write_confirmation_seconds_count").should be > 0
      value.call(%(store_request_duration_seconds_count{operation="create"})).should be > 0
      value.call(%(store_errors_total{operation="create"})).should eq 0
      value.call("store_outage_seconds").should be < 0.1

      cluster.servers[2].abort
      eventually { cluster.alive.sum { |server| cluster.node(server).failovers } >= 1 }

      cluster.without_store do
        expect_raises(TaskHive::ClientError, /NOSTORE/) { client.set("k", 2_i64, consistency: "durable") }
        value.call("store_outage_seconds").should be > 0
        value.call(%(store_errors_total{operation="create"})).should be > 0
        value.call(%(command_errors_total{code="NOSTORE"})).should eq 1
      end
    ensure
      admin.try(&.close)
      cluster.close
    end
  end
end

describe TaskHive::Config do
  it "reads YAML" do
    config = TaskHive::Config.from_yaml(<<-YAML)
      host: 0.0.0.0
      port: 7500
      admin_port: 9100
      workers: 4
      store: s3://bucket/taskhive
      slots: 64
      shard_depths:
        sessions: 2
      eviction: allkeys-lru
      max_connections: 5000
      replication_factor: 3
      write_consistency: replicated
      flush_interval_ms: 250
      lease_ttl_ms: 5000
      drain_on_shutdown: true
      acls:
        - "secret123:app:*=rwsa"
    YAML

    config.host.should eq "0.0.0.0"
    config.port.should eq 7500
    config.admin_port.should eq 9100
    config.store.should eq "s3://bucket/taskhive"
    config.eviction_policy.should eq TaskHive::EvictionPolicy::AllKeysLRU
    config.max_connections.should eq 5000
    config.drain_on_shutdown.should be_true
    config.acls.size.should eq 1

    settings = config.cluster_settings
    settings.slots.should eq 64
    settings.depth_rules.should eq({"sessions" => 2})
    settings.replication_factor.should eq 3
    settings.write_consistency.should eq "replicated"
    settings.flush_interval.should eq 250.milliseconds
    settings.lease_ttl.should eq 5.seconds
    settings.journal.should eq "taskhive-journal/7500"
  end

  it "keeps a journal by default if there is something to come back to" do
    {
      "port: 1"                                                      => nil,
      "store: mem://x"                                               => nil,
      "store: file:///x\nport: 7421"                                 => "taskhive-journal/7421",
      "store: file:///x\njournal: /var/lib/taskhive"                 => "/var/lib/taskhive",
      "store: file:///x\njournal_enabled: false\nrecovery_wait_s: 5" => nil,
    }.each { |yaml, journal| TaskHive::Config.from_yaml(yaml).cluster_settings.journal.should eq journal }
  end

  it "rejects unknown keys and values out of range" do
    expect_raises(YAML::ParseException) { TaskHive::Config.from_yaml("snapshot_path: /tmp/x") }
    ["slots: 0", "lease_ttl_ms: 1", "replication_factor: 0", "write_consistency: maybe", "flush_interval_ms: 0"].each do |yaml|
      expect_raises(ArgumentError) { TaskHive::Config.from_yaml(yaml).cluster_settings }
    end
    expect_raises(ArgumentError) { TaskHive::Config.from_yaml("eviction: random").eviction_policy }
  end
end

# Yields contexts for a server and its clients, with a certificate for localhost.
private def with_certificate(&)
  directory = File.tempname("taskhive", "tls")
  Dir.mkdir(directory)
  key, cert = "#{directory}/key.pem", "#{directory}/cert.pem"
  begin
    Process.run("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert, "-days", "1",
                            "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"]).success?.should be_true
    context = OpenSSL::SSL::Context::Server.new
    context.certificate_chain = cert
    context.private_key = key
    trust = OpenSSL::SSL::Context::Client.new
    trust.ca_certificates = cert
    yield context, trust
  ensure
    File.delete?(key)
    File.delete?(cert)
    Dir.delete(directory)
  end
end

describe "TLS" do
  it "encrypts connections, and a silent client doesn't keep others waiting" do
    with_certificate do |context, trust|
      server = TaskHive::Server.new("localhost", 0, tls_context: context, workers: 2)
      spawn server.start
      silent = TCPSocket.new("localhost", server.port.not_nil!)
      begin
        client = TaskHive::Client.new("localhost", server.port.not_nil!, tls: trust)
        client.set("a", 1_i64).should be_true
        client.get("a").should eq 1_i64
        # All of these write while the client's reader waits, and need several records.
        done = Channel(Exception?).new
        watched = client.watch("big", buffer_size: 100)
        8.times do |i|
          spawn do
            text = i.to_s * 300_000
            5.times { client.set("big.k#{i}", text); client.get("big.k#{i}").should eq text }
            done.send(nil)
          rescue ex
            done.send(ex)
          end
        end
        8.times { done.receive.should be_nil }
        40.times { watched.receive?(2.seconds).should_not be_nil }
        client.close
        expect_raises(TaskHive::TLSSocket::Error, /certificate/) { TaskHive::Client.new("localhost", server.port.not_nil!, tls: true) }
        # Closed connections must not linger.
        eventually { server.connection_count == 0 }
      ensure
        silent.close
        server.close
      end
    end
  end

  it "protects the connections between nodes" do
    with_certificate do |context, trust|
      with_cluster do |cluster|
        servers = Array.new(2) do |i|
          server = TaskHive::Server.new(
            "localhost", 0, storage: TaskHive::Storage::ObjectStorage.new(cluster.store), settings: cluster.settings,
            node_name: "tls#{i}", tls_context: context, peer_tls: trust, workers: 2
          )
          spawn server.start
          server
        end
        cluster.servers.concat(servers)
        cluster.settle
        clients = servers.map { |server| TaskHive::Client.new("localhost", server.port.not_nil!, tls: trust) }
        100.times { |i| clients[i % 2].set("k#{i}", "x" * i * 100, consistency: "replicated").should be_true }
        100.times { |i| clients[i % 2].get("k#{i}", consistency: "primary").should eq "x" * i * 100 }
        clients.each(&.close)
      end
    end
  end
end

describe TaskHive::Config do
  it "knows whether others can connect" do
    config = TaskHive::Config.new
    config.local?.should be_true
    {"127.0.0.1" => true, "127.1.2.3" => true, "::1" => true, "localhost" => true, "0.0.0.0" => false, "::" => false, "10.0.0.1" => false, "example.com" => false}.each do |host, local|
      config.host = host
      config.local?.should eq local
    end
  end
end
