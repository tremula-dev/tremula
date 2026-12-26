require "file_utils"
require "./cluster_helper"

private alias Token = TaskHive::Security::AuthToken

private def with_directory(&)
  directory = File.tempname("taskhive", "secrets")
  Dir.mkdir(directory)
  begin
    yield directory
  ensure
    FileUtils.rm_rf(directory)
  end
end

private def config(yaml : String) : TaskHive::Config
  TaskHive::Config.from_yaml(yaml)
end

# A server that uses these secrets, like the program starts it.
private def with_server(secrets : TaskHive::Secrets, &)
  server = TaskHive::Server.new(port: 0, auth: secrets.auth, tls_context: secrets.tls_context, workers: 2)
  server.secrets = secrets
  spawn server.start
  begin
    yield server, server.port.not_nil!
  ensure
    server.close
  end
end

private def make_certificate(directory : String, name : String = "") : {String, String}
  key, cert = "#{directory}/#{name}key.pem", "#{directory}/#{name}cert.pem"
  Process.run("openssl", [
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=localhost",
    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-keyout", key, "-out", cert,
  ]).success?.should be_true
  {key, cert}
end

private def trusting(cert : String) : OpenSSL::SSL::Context::Client
  OpenSSL::SSL::Context::Client.new.tap { |context| context.ca_certificates = cert }
end

describe Token do
  it "reads tokens and hashes of tokens" do
    plain = Token.parse("s3cret:app:sessions=rw,*=r")
    hashed = Token.parse("sha256:#{Digest::SHA256.hexdigest("s3cret").upcase}:app:sessions=rw,*=r")
    hashed.should eq plain
    plain.name.should eq "app"
    plain.allows?(:write, "sessions.s1").should be_true
    plain.allows?(:write, "other").should be_false
    plain.inspect.should_not contain "s3cret"
  end

  it "doesn't repeat tokens in errors" do
    {"s3cret", "s3cret:app", "s3cret:app:x", "s3cret:app:x=q", ":app:x=r", "s3cret::x=r", "sha256:s3cret:app:x=r"}.each do |spec|
      error = expect_raises(ArgumentError) { Token.parse(spec) }
      error.message.not_nil!.should_not contain "s3cret"
    end
  end
end

describe TaskHive::Secrets do
  it "replaces tokens while clients are connected" do
    with_directory do |directory|
      file = "#{directory}/tokens"
      File.write(file, "# Who may do what\none:first:*=rw\n\ntwo:second:*=rw\nthree:third:*=rw\n")
      secrets = TaskHive::Secrets.new(config("acl_file: #{file}"))
      with_server(secrets) do |server, port|
        clients = {"one", "two", "three"}.map do |token|
          TaskHive::Client.new("127.0.0.1", port).tap(&.auth(token))
        end
        clients.each(&.set("k", 1_i64))
        secrets.reload(server).should be_false

        # The first one stays, the second is gone, and the third may do less.
        File.write(file, "one:first:*=rw\nthree:third:*=r\nfour:fourth:*=rw\n")
        secrets.reload(server).should be_true
        clients[0].get("k").should eq 1
        eventually { clients[1].closed? && clients[2].closed? }
        again = TaskHive::Client.new("127.0.0.1", port)
        expect_raises(TaskHive::ClientError, /NOAUTH/) { again.auth("two") }
        again.auth("three")
        again.get("k").should eq 1
        expect_raises(TaskHive::ClientError, /NOPERM/) { again.set("k", 2_i64) }
        again.auth("four")
        again.set("k", 2_i64)

        # A mistake changes nothing.
        {"", "one:first", "one:a:*=r\none:b:*=r"}.each do |wrong|
          File.write(file, wrong)
          secrets.reload(server).should be_false
          secrets.failing?.should be_true
        end
        File.delete(file)
        secrets.reload(server).should be_false
        clients[0].get("k").should eq 2
        server.auth.enabled?.should be_true
        File.write(file, "one:first:*=rw")
        secrets.reload(server).should be_true
        secrets.failing?.should be_false
        clients[0].get("k").should eq 2
        clients.each(&.close)
        again.close
      end
    end
  end

  it "notices new files by itself" do
    with_directory do |directory|
      file = "#{directory}/tokens"
      File.write(file, "one:first:*=rw")
      secrets = TaskHive::Secrets.new(config("acl_file: #{file}"))
      with_server(secrets) do |server, port|
        secrets.watch(server, 10.milliseconds)
        File.write(file, "two:first:*=rw")
        eventually do
          client = TaskHive::Client.new("127.0.0.1", port)
          client.auth("two")
          client.close
          true
        rescue TaskHive::ClientError
          false
        end
      end
    end
  end

  it "uses new certificates for new connections" do
    with_directory do |directory|
      key, cert = make_certificate(directory)
      new_key, new_cert = make_certificate(directory, "new-")
      old_trust, new_trust = trusting(cert), trusting(new_cert)
      secrets = TaskHive::Secrets.new(config("tls_cert: #{cert}\ntls_key: #{key}"))
      with_server(secrets) do |server, port|
        before = TaskHive::Client.new("localhost", port, tls: old_trust)
        before.set("k", 1_i64)

        # Halfway through, they don't belong together.
        File.copy(new_cert, cert)
        secrets.reload(server).should be_false
        TaskHive::Client.new("localhost", port, tls: old_trust).get("k").should eq 1

        File.copy(new_key, key)
        secrets.reload(server).should be_true
        TaskHive::Client.new("localhost", port, tls: new_trust).get("k").should eq 1
        expect_raises(OpenSSL::SSL::Error | IO::Error) { TaskHive::Client.new("localhost", port, tls: old_trust).ping }
        before.get("k").should eq 1
      end
    end
  end

  it "rejects what can't be right" do
    with_directory do |directory|
      File.write("#{directory}/short", "abc")
      File.write("#{directory}/empty", "# nothing")
      {
        "acl_file: #{directory}/missing"                       => /missing/,
        "acl_file: #{directory}/empty"                         => /no tokens/,
        "store: mem://x\npeer_secret_file: #{directory}/short" => /at least 16/,
        "store: mem://x\npeer_secret_file: #{directory}/empty" => /no secret/,
        "tls_cert: x"                                          => /Both/,
      }.each { |yaml, message| expect_raises(ArgumentError | File::Error, message) { TaskHive::Secrets.new(config(yaml)) } }
      expect_raises(ArgumentError, /needs a store/) { config("peer_secret_file: x").cluster_settings }
    end
  end
end

describe "The secret of a cluster" do
  it "can be replaced while it runs" do
    with_directory do |directory|
      file = "#{directory}/secret"
      former, other = "a" * 32, "b" * 32
      cluster = TestCluster.new
      begin
        cluster.peer_secrets = [TaskHive::Secrets::IN_STORE]
        3.times { cluster.add }
        cluster.settle
        secrets = cluster.servers.map do
          File.write(file, TaskHive::Secrets::IN_STORE)
          TaskHive::Secrets.new(config("store: mem://x\npeer_secret_file: #{file}"))
        end
        # From the one in the object store to one that isn't there, and then to another one.
        [[TaskHive::Secrets::IN_STORE, former], [former, TaskHive::Secrets::IN_STORE], [former], [former, other], [other, former], [other]].each do |lines|
          File.write(file, lines.join('\n'))
          cluster.servers.each_with_index do |server, i|
            secrets[i].reload(server).should be_true
            cluster.client(server).incr("k", consistency: "durable")
          end
        end
        cluster.client(cluster.servers[0]).get("k", consistency: "primary").should eq 18

        # Those who only know what was used before can't join any more.
        cluster.servers.each do |server|
          [former, cluster.manifest.secret].each do |secret|
            client = TaskHive::Client.new("127.0.0.1", server.port.not_nil!)
            expect_raises(TaskHive::ClientError, /NOAUTH/) { client.auth(secret) }
            client.close
          end
        end
        cluster.peer_secrets = [other]
        cluster.add
        cluster.settle
        cluster.check_copies
      ensure
        cluster.close
      end
    end
  end
end
