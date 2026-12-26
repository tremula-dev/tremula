module Pathological
  # Parses filter expressions into AST nodes
  class FilterParser
    def self.parse(expression : String) : FilterExpression
      new(expression).parse
    end

    def initialize(@expression : String)
      @pos = 0
      @tokens = [] of String
      @token_pos = 0
    end

    def parse : FilterExpression
      tokenize
      @token_pos = 0
      parse_or_expression
    end

    # Tokenize the expression into a flat array of tokens
    private def tokenize
      @pos = 0
      @tokens.clear
      
      while @pos < @expression.size
        skip_whitespace
        break if @pos >= @expression.size
        
        char = @expression[@pos]
        case char
        when '(', ')', '@', '.', '[', ']', ','
          @tokens << char.to_s
          @pos += 1
        when '"'
          @tokens << parse_string_literal
        when '&'
          if peek_char == '&'
            @tokens << "&&"
            @pos += 2
          else
            raise "Invalid character '&' at position #{@pos}"
          end
        when '|'
          if peek_char == '|'
            @tokens << "||"
            @pos += 2
          else
            raise "Invalid character '|' at position #{@pos}"
          end
        when '!'
          if peek_char == '='
            @tokens << "!="
            @pos += 2
          else
            @tokens << "!"
            @pos += 1
          end
        when '='
          if peek_char == '='
            @tokens << "=="
            @pos += 2
          else
            raise "Invalid character '=' at position #{@pos}"
          end
        when '<'
          if peek_char == '='
            @tokens << "<="
            @pos += 2
          else
            @tokens << "<"
            @pos += 1
          end
        when '>'
          if peek_char == '='
            @tokens << ">="
            @pos += 2
          else
            @tokens << ">"
            @pos += 1
          end
        else
          if char.ascii_alphanumeric? || char == '_'
            @tokens << parse_identifier
          elsif char.ascii_number? || char == '-'
            @tokens << parse_number
          else
            raise "Unexpected character '#{char}' at position #{@pos}"
          end
        end
      end
    end

    private def skip_whitespace
      while @pos < @expression.size && @expression[@pos].ascii_whitespace?
        @pos += 1
      end
    end

    private def peek_char : Char?
      return nil if @pos + 1 >= @expression.size
      @expression[@pos + 1]
    end

    private def parse_string_literal : String
      @pos += 1 # Skip opening quote
      start = @pos
      
      while @pos < @expression.size && @expression[@pos] != '"'
        if @expression[@pos] == '\\'
          @pos += 1 # Skip escape character
        end
        @pos += 1
      end
      
      if @pos >= @expression.size
        raise "Unterminated string literal"
      end
      
      result = @expression[start...@pos]
      @pos += 1 # Skip closing quote
      "\"#{result}\""
    end

    private def parse_identifier : String
      start = @pos
      while @pos < @expression.size && (@expression[@pos].ascii_alphanumeric? || @expression[@pos] == '_')
        @pos += 1
      end
      @expression[start...@pos]
    end

    private def parse_number : String
      start = @pos
      if @expression[@pos] == '-'
        @pos += 1
      end
      
      while @pos < @expression.size && (@expression[@pos].ascii_number? || @expression[@pos] == '.')
        @pos += 1
      end
      
      @expression[start...@pos]
    end

    private def current_token : String?
      return nil if @token_pos >= @tokens.size
      @tokens[@token_pos]
    end

    private def consume_token : String?
      token = current_token
      @token_pos += 1
      token
    end

    private def expect_token(expected : String)
      token = consume_token
      if token != expected
        raise "Expected '#{expected}', got '#{token || "end of expression"}'"
      end
    end

    # Grammar: or_expr := and_expr ('||' and_expr)*
    private def parse_or_expression : FilterExpression
      expr = parse_and_expression
      
      while current_token == "||"
        consume_token # consume '||'
        right = parse_and_expression
        expr = LogicalExpression.new("||", [expr, right])
      end
      
      expr
    end

    # Grammar: and_expr := not_expr ('&&' not_expr)*
    private def parse_and_expression : FilterExpression
      expr = parse_not_expression
      
      while current_token == "&&"
        consume_token # consume '&&'
        right = parse_not_expression
        expr = LogicalExpression.new("&&", [expr, right])
      end
      
      expr
    end

    # Grammar: not_expr := '!' not_expr | comparison_expr
    private def parse_not_expression : FilterExpression
      if current_token == "!"
        consume_token # consume '!'
        operand = parse_not_expression
        LogicalExpression.new("!", [operand])
      else
        parse_comparison_expression
      end
    end

    # Grammar: comparison_expr := primary ('==' | '!=' | '<' | '>' | '<=' | '>=') primary
    private def parse_comparison_expression : FilterExpression
      left = parse_primary_expression
      
      case current_token
      when "==", "!=", "<", ">", "<=", ">="
        operator = consume_token.not_nil!
        right = parse_primary_expression
        ComparisonExpression.new(left, operator, right)
      else
        left
      end
    end

    # Grammar: primary := '(' or_expr ')' | function_call | path_expr | literal
    private def parse_primary_expression : FilterExpression
      case current_token
      when "("
        consume_token # consume '('
        expr = parse_or_expression
        expect_token(")")
        expr
      when "@"
        parse_path_expression
      else
        # Check if it's a function call
        if current_token && peek_next_token == "("
          parse_function_expression
        else
          parse_literal_expression
        end
      end
    end

    private def peek_next_token : String?
      return nil if @token_pos + 1 >= @tokens.size
      @tokens[@token_pos + 1]
    end

    # Parse @.path.to.value[index] expressions
    private def parse_path_expression : FilterExpression
      expect_token("@")
      
      # Parse the path part using existing path parser logic
      path_tokens = [] of String
      
      while current_token && (current_token == "." || current_token == "[" || current_token.not_nil!.match(/^[a-zA-Z_][a-zA-Z0-9_]*$/) || current_token.not_nil!.match(/^\d+$/))
        path_tokens << consume_token.not_nil!
        
        # For bracket expressions, consume until closing bracket
        if path_tokens.last == "["
          while current_token && current_token != "]"
            path_tokens << consume_token.not_nil!
          end
          if current_token == "]"
            path_tokens << consume_token.not_nil!
          end
        end
      end
      
      # Convert tokens back to path string and parse
      path_string = path_tokens.join("")
      segments = PathParser.parse(path_string)
      PathExpression.new(segments)
    end

    # Parse function calls like exists(@.path)
    private def parse_function_expression : FilterExpression
      name = consume_token.not_nil!
      expect_token("(")
      
      arguments = [] of FilterExpression
      
      unless current_token == ")"
        arguments << parse_or_expression
        
        while current_token == ","
          consume_token # consume ','
          arguments << parse_or_expression
        end
      end
      
      expect_token(")")
      FunctionExpression.new(name, arguments)
    end

    # Parse literals: strings, numbers, booleans, null
    private def parse_literal_expression : FilterExpression
      token = consume_token
      return LiteralExpression.new(nil) unless token
      
      case token
      when /^".*"$/
        # String literal - remove quotes and handle escapes
        content = token[1..-2]
        LiteralExpression.new(content)
      when /^-?\d+$/
        # Integer literal
        LiteralExpression.new(token.to_i32)
      when /^-?\d+\.\d+$/
        # Float literal
        LiteralExpression.new(token.to_f64)
      when "true"
        LiteralExpression.new(true)
      when "false"
        LiteralExpression.new(false)
      when "null"
        LiteralExpression.new(nil)
      else
        raise "Unexpected token '#{token}'"
      end
    end
  end
end