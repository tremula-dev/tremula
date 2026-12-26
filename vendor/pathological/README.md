# Pathological

A Crystal library for navigating complex nested data structures using JSONPath/JQ-like expressions. Pathological provides an abstract navigator framework that allows implementors to define custom handlers for different data sources while the library handles path parsing and traversal logic.

## Key Features

- **JQ-like syntax**: Support for complex path expressions like `users[0].profile.name`
- **Abstract navigation**: Pluggable handlers for different data storage backends
- **Comprehensive path operations**: Key access, array indexing, wildcards, slicing, recursive descent, filtering
- **Path creation**: `mkdir -p` style path creation with `ensure_path`
- **Type safety**: Built-in type checking with descriptive error messages
- **Segment-by-segment processing**: Simplifies handler implementation by resolving one segment at a time

## Path Expression Syntax

- `key` - Simple key access
- `[123]` - Array index access (supports negative indices)
- `[*]` - Wildcard (all elements)
- `[1:3]` - Array slicing (start:end)
- `..key` - Recursive descent (find key at any depth)
- `[?(@.field > value)]` - Filtering (basic expressions)

## Installation

1. Add the dependency to your `shard.yml`:

   ```yaml
   dependencies:
     pathological:
       github: stephenbelanger/pathological
   ```

2. Run `shards install`

## Quick Start

```crystal
require "pathological"
require "json"

# Using the built-in JSON navigator
navigator = Pathological::JsonNavigator.new
data = JSON.parse(%({"users": [{"name": "Alice", "age": 30}, {"name": "Bob", "age": 25}]}))

# Navigate to specific values
first_user = navigator.navigate("users[0]", data)
alice_age = navigator.navigate("users[0].age", data)
all_names = navigator.navigate("users[*].name", data)

# Check if paths exist
has_users = navigator.path_exists?("users", data)
has_profile = navigator.path_exists?("users[0].profile", data)

# Get type information
user_type = navigator.path_type("users[0]", data) # => "object"
age_type = navigator.path_type("users[0].age", data) # => "integer"

# Create missing paths
navigator.ensure_path("config.database.host", data)
```

## Usage Examples

### Basic Navigation

```crystal
require "pathological"
require "json"

data = JSON.parse(%(
{
  "name": "John Doe",
  "address": {
    "street": "123 Main St",
    "city": "Anytown"
  },
  "hobbies": ["reading", "cycling", "cooking"],
  "friends": [
    {"name": "Alice", "age": 28},
    {"name": "Bob", "age": 32}
  ]
}
))

navigator = Pathological::JsonNavigator.new

# Simple key access
name = navigator.navigate("name", data).as_s # => "John Doe"

# Nested key access
city = navigator.navigate("address.city", data).as_s # => "Anytown"

# Array index access
first_hobby = navigator.navigate("hobbies[0]", data).as_s # => "reading"
last_hobby = navigator.navigate("hobbies[-1]", data).as_s # => "cooking"

# Complex nested access
friend_name = navigator.navigate("friends[1].name", data).as_s # => "Bob"
```

### Advanced Features

```crystal
# Array slicing
middle_hobbies = navigator.navigate("hobbies[1:3]", data) # ["cycling", "cooking"]

# Wildcard access
all_hobbies = navigator.navigate("hobbies[*]", data) # All hobby values
friend_names = navigator.navigate("friends[*].name", data) # All friend names

# Recursive descent (find all 'name' keys at any depth)
all_names = navigator.navigate("..name", data) # ["John Doe", "Alice", "Bob"]

# Path existence checking
has_email = navigator.path_exists?("email", data) # => false
has_first_friend = navigator.path_exists?("friends[0]", data) # => true

# Type information
name_type = navigator.path_type("name", data) # => "string"
friends_type = navigator.path_type("friends", data) # => "array"

# Path creation (like mkdir -p)
empty_data = JSON.parse("{}")
navigator.ensure_path("config.database.settings", empty_data)
# Creates: {"config": {"database": {"settings": {}}}}
```

### Error Handling

```crystal
begin
  navigator.navigate("nonexistent.path", data)
rescue ex : Pathological::PathNotFoundError
  puts "Path not found: #{ex.message}"
end

begin
  navigator.navigate("name[0]", data) # Trying to index a string
rescue ex : Pathological::WrongTypeError
  puts "Type error: #{ex.message}"
end

begin
  navigator.navigate("hobbies[10]", data) # Index out of bounds
rescue ex : Pathological::IndexOutOfBoundsError
  puts "Index error: #{ex.message}"
end
```

## Custom Navigators

You can create custom navigators for your own data structures:

```crystal
class MyNavigator < Pathological::Navigator(MyDataType)
  def handle_key_access(current, key, current_path, original_path)
    # Implement key access for your data type
    case current
    when MyHashType
      current.get_value(key) || raise Pathological::PathNotFoundError.new(original_path, current_path)
    else
      raise Pathological::WrongTypeError.new(original_path, current_path, "Hash", get_type_name(current))
    end
  end

  def handle_index_access(current, index, current_path, original_path)
    # Implement array index access for your data type
    case current
    when MyArrayType
      current.get_at_index(index) || raise Pathological::IndexOutOfBoundsError.new(original_path, index, current.size)
    else
      raise Pathological::WrongTypeError.new(original_path, current_path, "Array", get_type_name(current))
    end
  end

  # ... implement other required methods

  def get_type_name(value)
    # Return human-readable type name
  end
end
```

See `examples/custom_navigator.cr` for a complete example.

## Abstract Design Benefits

The abstract navigator design allows Pathological to work with any data source:

- **In-memory data structures** (like JSON::Any, Hash, Array)
- **Database records** (lazy loading data as paths are traversed)
- **File systems** (treating directories as hashes, files as values)
- **Remote APIs** (fetching data on-demand as paths are accessed)
- **Configuration systems** (with type validation and defaults)

The navigator handles all path parsing and traversal logic, while implementors only need to focus on their specific data access patterns.

## API Documentation

### Navigator Methods

- `navigate(path, root)` - Navigate to a value using a path expression
- `navigate_segments(segments, root)` - Navigate using pre-parsed path segments
- `path_exists?(path, root)` - Check if a path exists
- `path_type(path, root)` - Get type information for a path
- `ensure_path(path, root)` - Create missing path segments (mkdir -p style)

### Error Types

- `Pathological::Error` - Base error class
- `Pathological::PathNotFoundError` - Path segment not found
- `Pathological::WrongTypeError` - Type mismatch for operation
- `Pathological::InvalidPathError` - Malformed path expression
- `Pathological::IndexOutOfBoundsError` - Array index out of bounds
- `Pathological::PathConflictError` - Path creation conflict

### Path Segments

- `KeySegment` - Simple key access (`key`)
- `IndexSegment` - Array index (`[123]`)
- `WildcardSegment` - Wildcard access (`[*]`)
- `SliceSegment` - Array slicing (`[1:3]`)
- `RecursiveSegment` - Recursive descent (`..key`)
- `FilterSegment` - Filtered access (`[?(@.field > value)]`)

## Running Examples

```bash
# Basic usage example
crystal examples/basic_usage.cr

# Custom navigator example
crystal examples/custom_navigator.cr
```

## Running Tests

```bash
crystal spec
```

## Contributing

1. Fork it (<https://github.com/stephenbelanger/pathological/fork>)
2. Create your feature branch (`git checkout -b my-new-feature`)
3. Commit your changes (`git commit -am 'Add some feature'`)
4. Push to the branch (`git push origin my-new-feature`)
5. Create a new Pull Request

## License

MIT License. See LICENSE file for details.

## Contributors

- [Stephen Belanger](https://github.com/stephenbelanger) - creator and maintainer
