require "./spec_helper"

describe TaskHive::Wire do
  describe TaskHive::Wire::Codec do
    it "round-trips all supported Value types including nested structures, Bytes, Time, and Set" do
      now = Time.utc(2026, 12, 24, 10, 30, 0, nanosecond: 123_456_789)
      token = Bytes[0xde, 0xad, 0xbe, 0xef]
      tags = Set(TaskHive::Value).new
      tags << "admin"
      tags << "beta"
      tags << 42_i64

      list = Array(TaskHive::Value).new
      list << "a"
      list << 1_i64
      list << false

      nested = Hash(String, TaskHive::Value).new
      nested["ok"] = true

      payload = Hash(String, TaskHive::Value).new
      payload["str"] = "hello"
      payload["int"] = -999_i64
      payload["float"] = 3.14159
      payload["bool"] = true
      payload["nil"] = nil
      payload["bytes"] = token
      payload["time"] = now
      payload["tags"] = tags
      payload["list"] = list
      payload["nested"] = nested

      encoded = TaskHive::Wire::Codec.encode_value(payload)
      decoded = TaskHive::Wire::Codec.decode_value(encoded).as(Hash(String, TaskHive::Value))

      decoded["str"].should eq "hello"
      decoded["int"].should eq -999_i64
      decoded["float"].should eq 3.14159
      decoded["bool"].should eq true
      decoded["nil"].should be_nil
      decoded["bytes"].should eq token
      decoded["time"].should eq now
      decoded["tags"].should eq tags
      decoded["list"].should eq ["a", 1_i64, false]
      decoded["nested"].as(Hash(String, TaskHive::Value))["ok"].should eq true
    end

    it "round-trips Request envelopes" do
      req = TaskHive::Wire::Request.new(
        op: "set",
        path: "sessions.abc.views",
        value: 42_i64,
        opts: Hash(String, TaskHive::Value){"ttl_ms" => 5000_i64, "nx" => true}
      )

      encoded = TaskHive::Wire::Codec.encode_request(req)
      decoded = TaskHive::Wire::Codec.decode_request(encoded)

      decoded.op.should eq "set"
      decoded.path.should eq "sessions.abc.views"
      decoded.value.should eq 42_i64
      decoded.opts.not_nil!["ttl_ms"].should eq 5000_i64
      decoded.opts.not_nil!["nx"].should eq true
    end
  end

  describe TaskHive::Wire::Frame do
    it "round-trips framed messages with id and frame type" do
      io = IO::Memory.new
      payload = TaskHive::Wire::Codec.encode_value("pong")
      frame = TaskHive::Wire::Frame.new(TaskHive::Wire::FrameType::Response, 12345_u16, payload)
      frame.write(io)
      io.rewind

      decoded = TaskHive::Wire::Frame.read(io)
      decoded.type.should eq TaskHive::Wire::FrameType::Response
      decoded.id.should eq 12345_u16
      TaskHive::Wire::Codec.decode_value(decoded.payload).should eq "pong"
    end
  end
end
