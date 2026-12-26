require "digest/crc32"
require "../errors"

module TaskHive
  module Storage
    # Raised if an object isn't what was stored.
    class DamagedError < Error
    end

    # Raised if data was written by a version of TaskHive that this one can't work with.
    class FormatError < Error
    end

    # The formats of what is stored and of what nodes tell each other.
    #
    # A new one is needed for every change that an older version wouldn't understand. `CURRENT` is
    # increased then, and what is only possible with it depends on the format that the cluster uses.
    # That stays the same until all nodes have been replaced and someone runs `cluster.upgrade`, so until
    # then it is possible to go back. `OLDEST` is the oldest one that this version can still use.
    module Format
      CURRENT = 1
      OLDEST  = 1

      ALL = OLDEST..CURRENT

      def self.check(format : Int32, supported : Range(Int32, Int32), what : String) : Nil
        return if supported.includes?(format)
        advice = format > supported.end ? "Use a newer version of TaskHive" : "Move it to a new place with the backup and restore commands of an older version of TaskHive that knows both"
        raise FormatError.new("#{what} has format #{format}, but this version only knows #{supported.begin} to #{supported.end}. #{advice}")
      end
    end

    # What every object in the object store is wrapped in, to notice when it was damaged:
    #
    #     "TKHV"  format (2 bytes)  0 (2)  head size (4)  CRC-32 of the rest (4)  CRC-32 of head and all before it (4)
    #
    # and then the data. Its first part, the head, can be read and checked without the rest. Numbers are
    # big-endian.
    module Envelope
      MAGIC = "TKHV"
      SIZE  = 20

      def self.wrap(data : Bytes, format : Int32, head : Int32 = 0) : Bytes
        object = Bytes.new(SIZE + data.size)
        data.copy_to(object + SIZE)
        seal(object, format, head)
      end

      # A buffer for an object that is written into it and then given to `seal`, so that large ones
      # aren't copied. `size` is how large the data will probably be.
      def self.buffer(size : Int) : IO::Memory
        io = IO::Memory.new(SIZE + size.clamp(64, MAX_BUFFER).to_i32)
        SIZE.times { io.write_byte(0_u8) }
        io
      end

      # More is only allocated when it is needed.
      private MAX_BUFFER = 64 * 1024 * 1024

      # Fills in the first `SIZE` bytes of an object, which has its data after them.
      def self.seal(object : Bytes, format : Int32, head : Int32 = 0) : Bytes
        object[0, SIZE].fill(0_u8)
        MAGIC.to_slice.copy_to(object)
        order.encode(format.to_u16, object[4, 2])
        order.encode(head.to_u32, object[8, 4])
        order.encode(Digest::CRC32.checksum(object[SIZE + head..]), object[12, 4])
        order.encode(head_checksum(object, head), object[16, 4])
        object
      end

      # The data of an object. Raises unless it is complete and unharmed.
      def self.unwrap(name : String, bytes : Bytes, supported : Range(Int32, Int32)) : Bytes
        head = check_head(name, bytes, supported)
        unless Digest::CRC32.checksum(bytes[SIZE + head..]) == order.decode(UInt32, bytes[12, 4])
          raise DamagedError.new("#{name} in the object store is damaged: wrong checksum")
        end
        bytes + SIZE
      end

      # The head of an object of which `bytes` is the beginning. Nil if that isn't enough.
      def self.head?(name : String, bytes : Bytes, supported : Range(Int32, Int32)) : Bytes?
        return nil if bytes.size >= SIZE && bytes.size < SIZE + order.decode(UInt32, bytes[8, 4])
        bytes[SIZE, check_head(name, bytes, supported)]
      end

      private def self.check_head(name : String, bytes : Bytes, supported : Range(Int32, Int32)) : Int32
        unless bytes.size >= SIZE && bytes[0, 4] == MAGIC.to_slice
          raise DamagedError.new("#{name} in the object store is damaged, or wasn't written by TaskHive")
        end
        head = order.decode(UInt32, bytes[8, 4])
        if head > bytes.size - SIZE || head_checksum(bytes, head.to_i32) != order.decode(UInt32, bytes[16, 4])
          raise DamagedError.new("#{name} in the object store is damaged: wrong checksum")
        end
        Format.check(order.decode(UInt16, bytes[4, 2]).to_i32, supported, "#{name} in the object store")
        head.to_i32
      end

      private def self.head_checksum(bytes : Bytes, head : Int32) : UInt32
        Digest::CRC32.update(bytes[SIZE, head], Digest::CRC32.checksum(bytes[0, 16]))
      end

      private def self.order
        IO::ByteFormat::BigEndian
      end
    end
  end
end
