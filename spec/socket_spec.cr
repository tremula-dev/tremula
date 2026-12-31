require "./spec_helper"

private BYTES = 8 * 1024 * 1024

# Two connected sockets.
private def with_sockets(& : TCPSocket, TCPSocket ->) : Nil
  server = TCPServer.new("127.0.0.1", 0)
  client = TCPSocket.new("127.0.0.1", server.local_address.port)
  accepted = server.accept
  yield client, accepted
ensure
  client.try(&.close)
  accepted.try(&.close)
  server.try(&.close)
end

describe "Sockets" do
  # Replies are written by whoever finds that a write is safe, while another fiber waits for requests.
  it "can be written to by a fiber of other threads while one waits for input" do
    with_sockets do |near, far|
      received = Channel(String | Exception).new(1)
      spawn do
        received.send(near.gets || "nothing")
      rescue ex
        received.send(ex)
      end
      sleep 50.milliseconds

      written = Channel(Exception?).new(1)
      Tremula::Cluster::Background.start do
        # More than fits into the buffers of the system.
        near.write(Bytes.new(BYTES, 1_u8))
        near.flush
        written.send(nil)
      rescue ex
        written.send(ex)
      end
      sleep 100.milliseconds

      far.read_timeout = 5.seconds
      data = Bytes.new(BYTES)
      far.read_fully(data)
      data.all?(1_u8).should be_true
      written.receive.should be_nil
      far.puts "done"
      far.flush
      received.receive.should eq "done"
    end
  end

  it "still give up writing after the timeout" do
    with_sockets do |near, _|
      spawn { near.gets rescue nil }
      sleep 50.milliseconds
      near.write_timeout = 200.milliseconds
      result = Channel(Exception?).new(1)
      Tremula::Cluster::Background.start do
        near.write(Bytes.new(BYTES, 1_u8))
        near.flush
        result.send(nil)
      rescue ex
        result.send(ex)
      end
      result.receive.should be_a(IO::TimeoutError)
    end
  end
end
