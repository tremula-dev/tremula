require "tremula/types"

# 1 and 1.0 are equal, also as members and within other values, but clients can tell them apart. Here, they differ.
module Exact
  def self.of(value : Tremula::Value) : Tremula::Value
    case value
    when Float64               then "float #{value}"
    when Array(Tremula::Value) then value.map { |item| of(item).as(Tremula::Value) }
    when Set(Tremula::Value)
      members = Set(Tremula::Value).new
      value.each { |member| members << of(member) }
      members
    when Hash(String, Tremula::Value) then value.transform_values { |item| of(item).as(Tremula::Value) }
    else                                   value
    end
  end
end
