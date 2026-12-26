module Pathological
  # Base class for all pathological errors
  abstract class Error < Exception
  end

  # Raised when a path segment cannot be found
  class PathNotFoundError < Error
    getter path : String
    getter segment : String

    def initialize(@path : String, @segment : String, message = nil)
      super(message || "Path segment '#{@segment}' not found in path '#{@path}'")
    end
  end

  # Raised when a path segment is the wrong type for the requested operation
  class WrongTypeError < Error
    getter path : String
    getter segment : String
    getter expected_type : String
    getter actual_type : String

    def initialize(@path : String, @segment : String, @expected_type : String, @actual_type : String, message = nil)
      super(message || "Expected #{@expected_type} at '#{@segment}' in path '#{@path}', got #{@actual_type}")
    end
  end

  # Raised when a path expression is malformed
  class InvalidPathError < Error
    getter path : String
    getter position : Int32?

    def initialize(@path : String, @position : Int32? = nil, message = nil)
      if pos = @position
        super(message || "Invalid path syntax in '#{@path}' at position #{pos}")
      else
        super(message || "Invalid path syntax in '#{@path}'")
      end
    end
  end

  # Raised when an array index is out of bounds
  class IndexOutOfBoundsError < Error
    getter path : String
    getter index : Int32
    getter size : Int32

    def initialize(@path : String, @index : Int32, @size : Int32, message = nil)
      super(message || "Array index #{@index} out of bounds (size: #{@size}) in path '#{@path}'")
    end
  end

  # Raised when trying to create a path that would require overwriting existing data
  class PathConflictError < Error
    getter path : String
    getter conflicting_segment : String

    def initialize(@path : String, @conflicting_segment : String, message = nil)
      super(message || "Cannot create path '#{@path}': segment '#{@conflicting_segment}' already exists with incompatible type")
    end
  end
end