module Pathological
  # Base class for filter expression AST nodes
  abstract class FilterExpression
  end

  # Path navigation expression like @.profile.settings.theme
  class PathExpression < FilterExpression
    getter path_segments : Array(PathSegment)

    def initialize(@path_segments : Array(PathSegment))
    end

    def ==(other : PathExpression)
      @path_segments == other.path_segments
    end
  end

  # Comparison operators: ==, !=, <, >, <=, >=
  class ComparisonExpression < FilterExpression
    getter left : FilterExpression
    getter operator : String
    getter right : FilterExpression

    def initialize(@left : FilterExpression, @operator : String, @right : FilterExpression)
    end

    def ==(other : ComparisonExpression)
      @left == other.left && @operator == other.operator && @right == other.right
    end
  end

  # Logical operators: &&, ||, !
  class LogicalExpression < FilterExpression
    getter operator : String
    getter operands : Array(FilterExpression)

    def initialize(@operator : String, @operands : Array(FilterExpression))
    end

    def ==(other : LogicalExpression)
      @operator == other.operator && @operands == other.operands
    end
  end

  # Literal values: "dark", 42, true, null
  class LiteralExpression < FilterExpression
    getter value : String | Int32 | Float64 | Bool | Nil

    def initialize(@value : String | Int32 | Float64 | Bool | Nil)
    end

    def ==(other : LiteralExpression)
      @value == other.value
    end
  end

  # Function calls like exists(@.profile), length(@.items)
  class FunctionExpression < FilterExpression
    getter name : String
    getter arguments : Array(FilterExpression)

    def initialize(@name : String, @arguments : Array(FilterExpression))
    end

    def ==(other : FunctionExpression)
      @name == other.name && @arguments == other.arguments
    end
  end
end