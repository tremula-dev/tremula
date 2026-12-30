require "tremula/errors"

module Tremula
  module Data
    # Bit-level operations directly on native Bytes nodes (feature flags,
    # DAU bitsets, permission masks) without needing a separate storage type.
    module Bitmap
      MAX_BIT_OFFSET = 64_i64 * 1024 * 1024 * 8 # 64 MiB safety cap

      def self.get_bit(bytes : Bytes, offset : Int64) : Int64
        raise ClientError.new("ERR", "Bit offset must be >= 0") if offset < 0
        byte_idx = offset >> 3
        return 0_i64 if byte_idx >= bytes.bytesize
        bit_pos = 7 - (offset & 7)
        ((bytes[byte_idx] >> bit_pos) & 1_u8).to_i64
      end

      # Returns {new_bytes, old_bit}.
      def self.set_bit(bytes : Bytes, offset : Int64, value : Int64) : {Bytes, Int64}
        raise ClientError.new("ERR", "Bit offset must be >= 0") if offset < 0
        raise ClientError.new("ERR", "Bit offset exceeds maximum") if offset >= MAX_BIT_OFFSET
        raise ClientError.new("ERR", "Bit value must be 0 or 1") unless value == 0 || value == 1

        byte_idx = (offset >> 3).to_i32
        target = if byte_idx >= bytes.bytesize
                   grown = Bytes.new(byte_idx + 1, 0_u8)
                   bytes.copy_to(grown) unless bytes.empty?
                   grown
                 else
                   bytes
                 end

        bit_pos = 7 - (offset & 7).to_i32
        mask = 1_u8 << bit_pos
        old_bit = (target[byte_idx] & mask) != 0_u8 ? 1_i64 : 0_i64

        if value == 1
          target[byte_idx] |= mask
        else
          target[byte_idx] &= ~mask
        end

        {target, old_bit}
      end

      def self.bit_count(bytes : Bytes, start_byte : Int64 = 0_i64, end_byte : Int64 = -1_i64) : Int64
        n = bytes.bytesize.to_i64
        return 0_i64 if n == 0

        s = start_byte < 0 ? n + start_byte : start_byte
        e = end_byte < 0 ? n + end_byte : end_byte
        s = 0_i64 if s < 0
        e = n - 1 if e >= n
        return 0_i64 if s > e || s >= n

        total = 0_i64
        (s..e).each do |i|
          total += bytes[i.to_i32].popcount.to_i64
        end
        total
      end

      def self.bit_op(op : String, inputs : Array(Bytes)) : Bytes
        case op.downcase
        when "not"
          raise ClientError.new("ERR", "BITOP NOT requires exactly one source") unless inputs.size == 1
          src = inputs[0]
          out = Bytes.new(src.bytesize)
          src.bytesize.times { |i| out[i] = ~src[i] }
          out
        when "and", "or", "xor"
          return Bytes.empty if inputs.empty?
          max_len = inputs.max_of(&.bytesize)
          out = Bytes.new(max_len, 0_u8)
          max_len.times do |i|
            acc = i < inputs[0].bytesize ? inputs[0][i] : 0_u8
            (1...inputs.size).each do |j|
              b = i < inputs[j].bytesize ? inputs[j][i] : 0_u8
              case op.downcase
              when "and" then acc &= b
              when "or"  then acc |= b
              when "xor" then acc ^= b
              end
            end
            out[i] = acc
          end
          out
        else
          raise ClientError.new("ERR", "Unknown bitop '#{op}' (expected and|or|xor|not)")
        end
      end
    end
  end
end
