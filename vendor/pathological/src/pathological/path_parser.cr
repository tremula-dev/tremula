module Pathological
  # Parses JQ-like path expressions into segments
  class PathParser
    def self.parse(path : String) : Array(PathSegment)
      new(path).parse
    end

    def initialize(@path : String)
      @pos = 0
      @segments = Array(PathSegment).new
    end

    def parse : Array(PathSegment)
      @pos = 0
      @segments.clear

      skip_whitespace
      
      # Handle root path
      if current_char == '.'
        advance
        if current_char == '.'
          # Recursive descent at root
          advance
          @segments << parse_recursive_segment
        end
      end

      while !at_end?
        skip_whitespace
        break if at_end?
        
        @segments << parse_segment
      end

      @segments
    rescue ex : Exception
      raise InvalidPathError.new(@path, @pos, ex.message)
    end

    private def parse_segment : PathSegment
      case current_char
      when '.'
        parse_dot_segment
      when '['
        parse_bracket_segment
      when '{'
        parse_multi_select_segment
      else
        parse_key_segment
      end
    end

    private def parse_dot_segment : PathSegment
      advance # Skip '.'
      skip_whitespace
      
      if current_char == '.'
        advance # Skip second '.'
        parse_recursive_segment
      else
        parse_segment
      end
    end

    private def parse_recursive_segment : PathSegment
      if at_end? || current_char == '[' || current_char == '.'
        RecursiveSegment.new
      else
        key = parse_identifier
        RecursiveSegment.new(key)
      end
    end

    private def parse_bracket_segment : PathSegment
      advance # Skip '['
      skip_whitespace

      case current_char
      when '*'
        advance
        skip_whitespace
        expect(']')
        WildcardSegment.new
      when '?'
        parse_filter_segment
      else
        parse_index_or_slice_segment
      end
    end

    private def parse_filter_segment : PathSegment
      advance # Skip '?'
      expect('(')
      
      start_pos = @pos
      paren_count = 1
      
      while !at_end? && paren_count > 0
        case current_char
        when '('
          paren_count += 1
        when ')'
          paren_count -= 1
        end
        advance
      end
      
      if paren_count > 0
        raise "Unclosed parentheses in filter expression"
      end
      
      expression_string = @path[start_pos...(@pos - 1)]
      skip_whitespace
      expect(']')
      
      # Parse the filter expression into AST
      filter_ast = FilterParser.parse(expression_string)
      FilterSegment.new(filter_ast)
    end

    private def parse_index_or_slice_segment : PathSegment
      start_index = nil
      end_index = nil
      
      # Parse first number or empty
      if current_char.ascii_number?
        start_index = parse_number
      elsif current_char == '-'
        advance
        start_index = -parse_number
      end
      
      skip_whitespace
      
      if current_char == ':'
        # This is a slice
        advance
        skip_whitespace
        
        # Parse end number or empty
        if current_char.ascii_number?
          end_index = parse_number
        elsif current_char == '-'
          advance
          end_index = -parse_number
        end
        
        skip_whitespace
        expect(']')
        SliceSegment.new(start_index, end_index)
      else
        # This is a simple index
        skip_whitespace
        expect(']')
        
        if start_index.nil?
          raise "Expected index number"
        end
        
        IndexSegment.new(start_index)
      end
    end

    private def parse_key_segment : PathSegment
      key = parse_identifier
      KeySegment.new(key)
    end

    private def parse_identifier : String
      start_pos = @pos
      
      unless current_char.ascii_letter? || current_char == '_'
        raise "Invalid identifier start character: '#{current_char}'"
      end
      
      while !at_end? && (current_char.ascii_alphanumeric? || current_char == '_')
        advance
      end
      
      @path[start_pos...@pos]
    end

    private def parse_number : Int32
      start_pos = @pos
      
      while !at_end? && current_char.ascii_number?
        advance
      end
      
      @path[start_pos...@pos].to_i32
    end

    private def skip_whitespace
      while !at_end? && current_char.ascii_whitespace?
        advance
      end
    end

    private def current_char : Char
      @path[@pos]
    end

    private def advance
      @pos += 1
    end

    private def at_end? : Bool
      @pos >= @path.size
    end

    private def parse_multi_select_segment : PathSegment
      advance # Skip '{'
      skip_whitespace

      fields = [] of MultiSelectSegment::Field
      
      # Handle empty selection
      if current_char == '}'
        advance
        return MultiSelectSegment.new(fields)
      end

      loop do
        skip_whitespace
        
        # Parse field specification (either "field" or "alias:source")
        field_name = parse_identifier
        skip_whitespace
        
        if current_char == ':'
          # This is an alias: "alias:source"
          advance # Skip ':'
          skip_whitespace
          
          # Parse the source, which could be a simple key or a path
          source_path = parse_field_source_path
          fields << MultiSelectSegment::Field.new(field_name, source_path)
        else
          # Simple field selection
          fields << MultiSelectSegment::Field.new(field_name)
        end
        
        skip_whitespace
        
        case current_char
        when ','
          advance # Skip comma
          skip_whitespace
        when '}'
          advance # Skip closing brace
          break
        else
          raise "Expected ',' or '}' in multi-select, got '#{current_char || "end of input"}'"
        end
      end

      MultiSelectSegment.new(fields)
    end

    # Parse field source path for aliases (supports paths like "profile.name" or "settings.theme")
    private def parse_field_source_path : Array(PathSegment)
      segments = [] of PathSegment
      
      # Parse the first segment
      if current_char == '.'
        # Handle dot prefix for current object reference
        advance # Skip '.'
        skip_whitespace
      end
      
      # Parse first identifier
      segments << KeySegment.new(parse_identifier)
      
      # Parse additional path segments
      while !at_end? && (current_char == '.' || current_char == '[')
        if current_char == '.'
          advance # Skip '.'
          skip_whitespace
          
          # Check for various segment types
          case current_char
          when 'a'..'z', 'A'..'Z', '_'
            # Regular identifier
            segments << KeySegment.new(parse_identifier)
          when '['
            # Could be array index, slice, wildcard, or filter
            segments << parse_bracket_segment
          else
            break # Not a valid path continuation
          end
        elsif current_char == '['
          # Direct bracket access (like users[0])
          segments << parse_bracket_segment
        else
          break
        end
      end
      
      segments
    end

    private def expect(char : Char)
      if at_end?
        raise "Expected '#{char}' but reached end of path"
      end
      
      if current_char != char
        raise "Expected '#{char}' but found '#{current_char}'"
      end
      
      advance
    end
  end
end