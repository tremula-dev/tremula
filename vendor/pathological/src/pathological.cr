require "./pathological/errors"
require "./pathological/path_segment"
require "./pathological/filter_expression"
require "./pathological/filter_parser"
require "./pathological/path_parser"
require "./pathological/navigator"
require "./pathological/json_navigator"

# Pathological is a Crystal library for navigating complex nested data structures
# using JSONPath/JQ-like expressions. It provides an abstract navigator framework
# that allows implementors to define custom handlers for different data sources
# while the library handles path parsing and traversal logic.
#
# ## Key Features
#
# - **JQ-like syntax**: Support for complex path expressions like `users[0].profile.name`
# - **Abstract navigation**: Pluggable handlers for different data storage backends
# - **Comprehensive path operations**: Key access, array indexing, wildcards, slicing, recursive descent, filtering
# - **Path creation**: `mkdir -p` style path creation with `ensure_path`
# - **Type safety**: Built-in type checking with descriptive error messages
# - **Segment-by-segment processing**: Simplifies handler implementation by resolving one segment at a time
#
# ## Path Expression Syntax
#
# - `key` - Simple key access
# - `[123]` - Array index access (supports negative indices)
# - `[*]` - Wildcard (all elements)
# - `[1:3]` - Array slicing (start:end)
# - `..key` - Recursive descent (find key at any depth)
# - `[?(@.field > value)]` - Filtering (basic expressions)
#
# ## Usage
#
# ```crystal
# require "pathological"
# require "json"
#
# # Using the built-in JSON navigator
# navigator = Pathological::JsonNavigator.new
# data = JSON.parse(%({"users": [{"name": "Alice", "age": 30}, {"name": "Bob", "age": 25}]}))
#
# # Navigate to specific values
# first_user = navigator.navigate("users[0]", data)
# alice_age = navigator.navigate("users[0].age", data)
# all_names = navigator.navigate("users[*].name", data)
#
# # Check if paths exist
# has_users = navigator.path_exists?("users", data)
# has_profile = navigator.path_exists?("users[0].profile", data)
#
# # Get type information
# user_type = navigator.path_type("users[0]", data) # => "object"
# age_type = navigator.path_type("users[0].age", data) # => "integer"
#
# # Create missing paths
# navigator.ensure_path("config.database.host", data)
# ```
#
# ## Custom Navigators
#
# To create a custom navigator for your data structure:
#
# ```crystal
# class MyNavigator < Pathological::Navigator(MyDataType)
#   def handle_key_access(current, key, current_path, original_path)
#     # Implement key access for your data type
#   end
#
#   def handle_index_access(current, index, current_path, original_path)
#     # Implement array index access for your data type
#   end
#
#   # ... implement other required methods
# end
# ```
module Pathological
  VERSION = "0.1.0"
end
