require "./spec_helper"

describe Tremula::Wire do
  describe Tremula::Wire::Codec do
    it "round-trips all supported Value types including nested structures, Bytes, Time, and Set" do
      now = Time.utc(2026, 12, 24, 10, 30, 0, nanosecond: 123_456_789)
      token = Bytes[0xde, 0xad, 0xbe, 0xef]
      tags = Set(Tremula::Value).new
      tags << "admin"
      tags << "beta"
      tags << 42_i64

      list = Array(Tremula::Value).new
      list << "a"
      list << 1_i64
      list << false

      nested = Hash(String, Tremula::Value).new
      nested["ok"] = true

      payload = Hash(String, Tremula::Value).new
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

      encoded = Tremula::Wire::Codec.encode_value(payload)
      decoded = Tremula::Wire::Codec.decode_value(encoded).as(Hash(String, Tremula::Value))

      decoded["str"].should eq "hello"
      decoded["int"].should eq -999_i64
      decoded["float"].should eq 3.14159
      decoded["bool"].should be_true
      decoded["nil"].should be_nil
      decoded["bytes"].should eq token
      decoded["time"].should eq now
      decoded["tags"].should eq tags
      decoded["list"].should eq ["a", 1_i64, false]
      decoded["nested"].as(Hash(String, Tremula::Value))["ok"].should be_true
    end

    it "round-trips Request envelopes" do
      req = Tremula::Wire::Request.new(
        op: "set",
        path: "sessions.abc.views",
        value: 42_i64,
        opts: Hash(String, Tremula::Value){"ttl_ms" => 5000_i64, "nx" => true}
      )

      encoded = Tremula::Wire::Codec.encode_request(req)
      decoded = Tremula::Wire::Codec.decode_request(encoded)

      decoded.op.should eq "set"
      decoded.path.should eq "sessions.abc.views"
      decoded.value.should eq 42_i64
      decoded.opts.not_nil!["ttl_ms"].should eq 5000_i64
      decoded.opts.not_nil!["nx"].should be_true
    end

    it "rejects nested forged CBOR lengths without huge allocations" do
      # 64 nested arrays each claiming 60,000 items inside a 64 KB frame.
      io = IO::Memory.new
      64.times do
        io.write_byte(0x9a_u8) # array with uint32 length
        io.write_bytes(60_000_u32, IO::ByteFormat::BigEndian)
      end
      io.write(Bytes.new(64_000, 0xf6_u8))
      forged = io.to_slice

      GC.collect
      before = GC.prof_stats.bytes_since_gc
      expect_raises(Tremula::Wire::DecodeError, /Truncated/) do
        Tremula::Wire::Codec.decode_value(forged, max_depth: 128)
      end
      (GC.prof_stats.bytes_since_gc - before).should be < 2_000_000

      # Same for nested forged maps.
      map_io = IO::Memory.new
      64.times do
        map_io.write_byte(0xba_u8) # map with uint32 length
        map_io.write_bytes(25_000_u32, IO::ByteFormat::BigEndian)
        map_io.write_byte(0x61_u8) # 1-byte text key "a"
        map_io.write_byte('a'.ord.to_u8)
      end
      map_io.write(Bytes.new(64_000, 0xf6_u8))

      GC.collect
      before = GC.prof_stats.bytes_since_gc
      expect_raises(Tremula::Wire::DecodeError, /Truncated/) do
        Tremula::Wire::Codec.decode_value(map_io.to_slice, max_depth: 128)
      end
      (GC.prof_stats.bytes_since_gc - before).should be < 2_000_000
    end
  end

  describe Tremula::Wire::Frame do
    it "round-trips framed messages with id and frame type" do
      io = IO::Memory.new
      payload = Tremula::Wire::Codec.encode_value("pong")
      frame = Tremula::Wire::Frame.new(Tremula::Wire::FrameType::Response, 12345_u16, payload)
      frame.write(io)
      io.rewind

      decoded = Tremula::Wire::Frame.read(io)
      decoded.type.should eq Tremula::Wire::FrameType::Response
      decoded.id.should eq 12345_u16
      Tremula::Wire::Codec.decode_value(decoded.payload).should eq "pong"
    end
  end
end
