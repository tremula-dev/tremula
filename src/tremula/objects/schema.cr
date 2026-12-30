require "base64"

module Tremula
  module Objects
    # The gate that checks objects against a JSON Schema. Its source is in `schema/`.
    module Schema
      # In the program itself, so that nobody has to look for the file.
      ENCODED = {{ system("base64 < #{__DIR__}/schema/schema.wasm").stringify }}

      class_getter component : Bytes { Base64.decode(ENCODED) }
    end
  end
end
