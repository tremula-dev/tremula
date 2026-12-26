module Pathological
  # Represents a single segment in a path expression
  abstract class PathSegment
    abstract def to_s(io : IO) : Nil
  end

  # A simple key access (e.g., "user", "name")
  class KeySegment < PathSegment
    getter key : String

    def initialize(@key : String)
    end

    def to_s(io : IO) : Nil
      io << @key
    end

    def ==(other : KeySegment)
      @key == other.key
    end
  end

  # An array index access (e.g., "[0]", "[123]")
  class IndexSegment < PathSegment
    getter index : Int32

    def initialize(@index : Int32)
    end

    def to_s(io : IO) : Nil
      io << "[" << @index << "]"
    end

    def ==(other : IndexSegment)
      @index == other.index
    end
  end

  # A wildcard array access (e.g., "[*]")
  class WildcardSegment < PathSegment
    def to_s(io : IO) : Nil
      io << "[*]"
    end

    def ==(other : WildcardSegment)
      true
    end
  end

  # A slice access (e.g., "[1:3]", "[:5]", "[2:]")
  class SliceSegment < PathSegment
    getter start_index : Int32?
    getter end_index : Int32?

    def initialize(@start_index : Int32? = nil, @end_index : Int32? = nil)
    end

    def to_s(io : IO) : Nil
      io << "["
      io << @start_index if @start_index
      io << ":"
      io << @end_index if @end_index
      io << "]"
    end

    def ==(other : SliceSegment)
      @start_index == other.start_index && @end_index == other.end_index
    end
  end

  # A recursive descent (e.g., "..key", "..")
  class RecursiveSegment < PathSegment
    getter key : String?

    def initialize(@key : String? = nil)
    end

    def to_s(io : IO) : Nil
      io << ".."
      io << @key if @key
    end

    def ==(other : RecursiveSegment)
      @key == other.key
    end
  end

  # A filtered array access (e.g., "[?(@.age > 18)]")
  class FilterSegment < PathSegment
    getter filter_expression : FilterExpression

    def initialize(@filter_expression : FilterExpression)
    end

    # Legacy constructor for backwards compatibility during transition
    def initialize(expression_string : String)
      @filter_expression = FilterParser.parse(expression_string)
    end

    def to_s(io : IO) : Nil
      io << "[?(" << expression_to_string(@filter_expression) << ")]"
    end

    def ==(other : FilterSegment)
      @filter_expression == other.filter_expression
    end

    # Helper method to convert FilterExpression back to string for display
    private def expression_to_string(expr : FilterExpression) : String
      case expr
      when PathExpression
        path_str = expr.path_segments.map(&.to_s).join("")
        if path_str.starts_with?('.')
          "@" + path_str
        else
          "@." + path_str
        end
      when ComparisonExpression
        "#{expression_to_string(expr.left)} #{expr.operator} #{expression_to_string(expr.right)}"
      when LogicalExpression
        case expr.operator
        when "!"
          "!#{expression_to_string(expr.operands.first)}"
        else
          expr.operands.map { |op| expression_to_string(op) }.join(" #{expr.operator} ")
        end
      when LiteralExpression
        case expr.value
        when String
          "\"#{expr.value}\""
        when Nil
          "null"
        else
          expr.value.to_s
        end
      when FunctionExpression
        args = expr.arguments.map { |arg| expression_to_string(arg) }.join(", ")
        "#{expr.name}(#{args})"
      else
        "unknown"
      end
    end
  end

  # A multi-field selection (e.g., "{name,age}", "{firstName:first_name,age}")
  class MultiSelectSegment < PathSegment
    struct Field
      getter output_key : String           # Key in output object
      getter source_path : Array(PathSegment)?  # Path to source value (nil = use output_key as simple key)
      
      def initialize(@output_key : String, @source_path : Array(PathSegment)? = nil)
      end

      def ==(other : Field)
        @output_key == other.output_key && @source_path == other.source_path
      end
    end
    
    getter fields : Array(Field)
    getter is_root_construction : Bool  # True if this is {..} at root level
    
    def initialize(@fields : Array(Field), @is_root_construction : Bool = false)
    end

    def to_s(io : IO) : Nil
      io << "{"
      @fields.each_with_index do |field, index|
        io << "," if index > 0
        if field.source_path.nil?
          # Simple field selection
          io << field.output_key
        else
          # Aliased field selection
          io << field.output_key << ":"
          field.source_path.not_nil!.each { |segment| io << segment }
        end
      end
      io << "}"
    end

    def ==(other : MultiSelectSegment)
      @fields == other.fields && @is_root_construction == other.is_root_construction
    end
  end
end