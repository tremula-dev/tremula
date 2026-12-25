module TaskHive
  alias Value = String |
                Bytes |
                Int64 |
                Float64 |
                Bool |
                Time |
                Array(Value) |
                Hash(String, Value) |
                Set(Value) |
                Nil

  module ValueHelpers
    def self.as_int64(value : Value) : Int64?
      case value
      when Int64
        value
      when String
        value.to_i64?
      else
        nil
      end
    end

    def self.as_float64(value : Value) : Float64?
      case value
      when Float64
        value
      when Int64
        value.to_f64
      when String
        value.to_f64?
      else
        nil
      end
    end

    def self.as_bool(value : Value) : Bool?
      case value
      when Bool
        value
      else
        nil
      end
    end

    def self.as_string(value : Value) : String?
      case value
      when String
        value
      else
        nil
      end
    end

    def self.estimate_bytes(value : Value) : Int64
      case value
      when String
        32_i64 + value.bytesize.to_i64
      when Bytes
        32_i64 + value.bytesize.to_i64
      when Int64, Float64, Time
        16_i64
      when Bool, Nil
        8_i64
      when Array(Value)
        total = 48_i64
        value.each { |item| total += estimate_bytes(item) }
        total
      when Hash(String, Value)
        total = 64_i64
        value.each { |k, v| total += 32_i64 + k.bytesize.to_i64 + estimate_bytes(v) }
        total
      when Set(Value)
        total = 64_i64
        value.each { |item| total += estimate_bytes(item) }
        total
      else
        16_i64
      end
    end
  end
end
