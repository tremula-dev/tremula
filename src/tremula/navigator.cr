require "pathological"
require "./node"

module Tremula
  # Expiration-aware Pathological::Navigator over Tremula::Node trees.
  # Supports full JQ/JSONPath read queries (keys, indices, wildcards, slices,
  # recursive descent, filter expressions, and multi-field projections) while
  # respecting cascading expiration at every ancestor.
  class TreeNavigator < Pathological::Navigator
    MAX_RECURSIVE_SEGMENTS =      2
    MAX_VISITED_NODES      = 50_000

    class QueryBudget
      @visited = 0

      def visit!(count : Int32 = 1) : Nil
        @visited += count
        if @visited > MAX_VISITED_NODES
          raise ClientError.new("TOOBIG", "Query exceeded the limit of #{MAX_VISITED_NODES} visited nodes")
        end
      end
    end

    getter current : Node
    getter effective_expiry : Time?

    def initialize(@root : Node, @now : Time = Time.utc, @budget : QueryBudget = QueryBudget.new)
      @current = @root
      @effective_expiry = @root.expires_at
      @projected_list = false
    end

    def navigate(segments : Array(Pathological::PathSegment)) : Nil
      if segments.count(&.is_a?(Pathological::RecursiveSegment)) > MAX_RECURSIVE_SEGMENTS
        raise ClientError.new("BADREQUEST", "Query may contain at most #{MAX_RECURSIVE_SEGMENTS} recursive descent segments")
      end
      super
    end

    def reset : Nil
      @current = @root
      @effective_expiry = @root.expires_at
      @projected_list = false
    end

    def current_value : Value
      @current.to_value(@now)
    end

    def handle_key_access(key : String) : Bool
      return false if @current.expired?(@now)

      case v = @current.value
      when MapData
        @projected_list = false
        if child = v[key]?
          return false if child.expired?(@now)
          @current = child
          update_effective_expiry(child.expires_at)
          true
        else
          false
        end
      when ListData
        if @projected_list
          projected = ListData.new
          v.each do |elem|
            next if elem.expired?(@now)
            if elem_map = elem.map?
              if child = elem_map[key]?
                projected << child unless child.expired?(@now)
              end
            end
          end
          @current = Node.new(projected)
          true
        else
          raise Pathological::WrongTypeError.new("", "", "map", get_type_name)
        end
      else
        raise Pathological::WrongTypeError.new("", "", "map", get_type_name)
      end
    end

    def handle_index_access(index : Int32) : Bool
      return false if @current.expired?(@now)

      case v = @current.value
      when ListData
        actual = index < 0 ? v.size + index : index
        return false if actual < 0 || actual >= v.size
        child = v[actual]
        return false if child.expired?(@now)
        @current = child
        update_effective_expiry(child.expires_at)
        true
      else
        raise Pathological::WrongTypeError.new("", "", "list", get_type_name)
      end
    end

    def handle_wildcard_access : Bool
      return false if @current.expired?(@now)

      case v = @current.value
      when ListData
        live = v.reject(&.expired?(@now))
        @current = Node.new(live)
        true
      when MapData
        live = ListData.new
        v.each_value { |child| live << child unless child.expired?(@now) }
        @current = Node.new(live)
        true
      else
        raise Pathological::WrongTypeError.new("", "", "list or map", get_type_name)
      end
    end

    protected def handle_wildcard_chaining(remaining_segments : Array(Pathological::PathSegment)) : Nil
      case v = @current.value
      when ListData
        results = ListData.new
        v.each do |elem|
          next if elem.expired?(@now)
          @budget.visit!
          sub_nav = TreeNavigator.new(elem, @now, @budget)
          begin
            sub_nav.navigate(remaining_segments)
            results << sub_nav.current
          rescue Pathological::PathNotFoundError
            # Skip elements that don't match remaining path
          rescue Pathological::IndexOutOfBoundsError
            # Skip out-of-bounds elements
          end
        end
        @current = Node.new(results)
      else
        raise Pathological::WrongTypeError.new("", "", "list", get_type_name)
      end
    end

    def handle_slice_access(start_index : Int32?, end_index : Int32?) : Bool
      return false if @current.expired?(@now)

      case v = @current.value
      when ListData
        size = v.size
        s = start_index || 0
        s = size + s if s < 0
        s = Math.max(0, s)

        e = end_index || size
        e = size + e if e < 0
        e = Math.min(size, e)

        sliced = s >= e ? ListData.new : v[s...e].reject(&.expired?(@now))
        @current = Node.new(sliced)
        @projected_list = true
        true
      else
        raise Pathological::WrongTypeError.new("", "", "list", get_type_name)
      end
    end

    def handle_recursive_access(key : String?) : Bool
      return false if @current.expired?(@now)

      results = ListData.new
      seen = Set(UInt64).new
      collect_recursive(@current, key, results, seen)
      @current = Node.new(results)
      true
    end

    protected def handle_recursive_chaining(remaining_segments : Array(Pathological::PathSegment)) : Nil
      case v = @current.value
      when ListData
        deduped = ListData.new
        seen = Set(UInt64).new
        v.each do |elem|
          deduped << elem if seen.add?(elem.object_id)
        end
        @current = Node.new(deduped)
      end
      handle_wildcard_chaining(remaining_segments)
    end

    def handle_filter_access(filter_expression : Pathological::FilterExpression) : Bool
      handle_filter_access_with_params(filter_expression, Pathological::EMPTY_PARAMS)
    end

    protected def handle_filter_access_with_params(
      filter_expression : Pathological::FilterExpression,
      params : Indexable(Pathological::ParamValue),
    ) : Bool
      return false if @current.expired?(@now)

      case v = @current.value
      when ListData
        filtered = ListData.new
        v.each do |item|
          next if item.expired?(@now)
          @budget.visit!
          if evaluate_filter_ast(item, filter_expression, params)
            filtered << item
          end
        end
        @current = Node.new(filtered)
        @projected_list = true
        true
      else
        raise Pathological::WrongTypeError.new("", "", "list", get_type_name)
      end
    end

    def handle_multi_select(fields : Array(Pathological::MultiSelectSegment::Field)) : Bool
      return false if @current.expired?(@now)

      result = MapData.new
      fields.each do |field|
        if source_path = field.source_path
          @budget.visit!
          sub_nav = TreeNavigator.new(@current, @now, @budget)
          begin
            sub_nav.navigate(source_path)
            result[field.output_key] = sub_nav.current
          rescue Pathological::PathNotFoundError
            # Omit missing fields
          end
        else
          case v = @current.value
          when MapData
            if child = v[field.output_key]?
              result[field.output_key] = child unless child.expired?(@now)
            end
          else
            raise Pathological::WrongTypeError.new("", "", "map", get_type_name)
          end
        end
      end
      @current = Node.new(result)
      true
    end

    # Navigation is only used to read, so nothing is ever created.
    def ensure_key_exists(key : String, create_arrays : Bool) : Bool
      false
    end

    def ensure_index_exists(index : Int32, create_arrays : Bool) : Bool
      false
    end

    def current_position_exists? : Bool
      !@current.expired?(@now)
    end

    def get_type_name : String
      @current.type_name
    end

    def save_state
      {@current, @effective_expiry, @projected_list}
    end

    def restore_state(state)
      @current, @effective_expiry, @projected_list = state
    end

    private def update_effective_expiry(exp : Time?) : Nil
      return unless exp
      if current_exp = @effective_expiry
        @effective_expiry = exp if exp < current_exp
      else
        @effective_expiry = exp
      end
    end

    private def collect_recursive(node : Node, key : String?, results : ListData, seen : Set(UInt64)) : Nil
      return if node.expired?(@now)
      @budget.visit!

      case v = node.value
      when MapData
        v.each do |k, child|
          next if child.expired?(@now)
          if (key.nil? || k == key) && seen.add?(child.object_id)
            results << child
          end
          collect_recursive(child, key, results, seen)
        end
      when ListData
        v.each do |child|
          next if child.expired?(@now)
          results << child if key.nil? && seen.add?(child.object_id)
          collect_recursive(child, key, results, seen)
        end
      end
    end

    private def evaluate_filter_ast(item : Node, expr : Pathological::FilterExpression, params : Indexable(Pathological::ParamValue)) : Bool
      case expr
      when Pathological::ComparisonExpression
        compare_exprs(item, expr.left, expr.operator, expr.right, params)
      when Pathological::LogicalExpression
        case expr.operator
        when "&&"
          return false unless evaluate_filter_ast(item, expr.left, params)
          if right = expr.right
            evaluate_filter_ast(item, right, params)
          else
            true
          end
        when "||"
          return true if evaluate_filter_ast(item, expr.left, params)
          if right = expr.right
            evaluate_filter_ast(item, right, params)
          else
            false
          end
        when "!"
          !evaluate_filter_ast(item, expr.left, params)
        else
          false
        end
      when Pathological::PathExpression
        node = resolve_filter_node(item, expr, params)
        node ? node_truthy?(node) : false
      when Pathological::LiteralExpression
        truthy?(expr.value)
      when Pathological::ParamExpression
        truthy?(params[expr.slot])
      else
        false
      end
    end

    # Zero-allocation comparison directly against Node / SlabHandle when comparing
    # a path expression against a literal or parameter.
    private def compare_exprs(
      item : Node,
      left_expr : Pathological::FilterExpression,
      op : String,
      right_expr : Pathological::FilterExpression,
      params : Indexable(Pathological::ParamValue),
    ) : Bool
      if left_expr.is_a?(Pathological::PathExpression) && (right_expr.is_a?(Pathological::LiteralExpression) || right_expr.is_a?(Pathological::ParamExpression))
        node = resolve_filter_node(item, left_expr, params)
        rhs = right_expr.is_a?(Pathological::LiteralExpression) ? right_expr.value : params[right_expr.slot]
        return compare_node_to_param(node, op, rhs)
      end
      left = eval_expr_value(item, left_expr, params)
      right = eval_expr_value(item, right_expr, params)
      compare_values(left, op, right)
    end

    @[AlwaysInline]
    private def compare_node_to_param(node : Node?, op : String, rhs : Pathological::ParamValue) : Bool
      return compare_values(nil, op, param_to_value(rhs)) unless node
      case nv = node.value
      when Int64
        case rhs
        when Int32   then compare_i64(nv, op, rhs.to_i64)
        when Int64   then compare_i64(nv, op, rhs)
        when Float64 then compare_f64(nv.to_f64, op, rhs)
        else              compare_values(nv, op, param_to_value(rhs))
        end
      when Float64
        case rhs
        when Int32   then compare_f64(nv, op, rhs.to_f64)
        when Int64   then compare_f64(nv, op, rhs.to_f64)
        when Float64 then compare_f64(nv, op, rhs)
        else              compare_values(nv, op, param_to_value(rhs))
        end
      when Bool
        case op
        when "==" then rhs.is_a?(Bool) && nv == rhs
        when "!=" then !rhs.is_a?(Bool) || nv != rhs
        else           false
        end
      when SlabHandle
        if nv.is_string? && rhs.is_a?(String)
          case op
          when "==" then nv.to_bytes_view == rhs.to_slice
          when "!=" then nv.to_bytes_view != rhs.to_slice
          else           compare_values(nv.to_value, op, rhs)
          end
        else
          compare_values(nv.to_value, op, param_to_value(rhs))
        end
      else
        compare_values(node.to_value(@now), op, param_to_value(rhs))
      end
    end

    @[AlwaysInline]
    private def compare_i64(l : Int64, op : String, r : Int64) : Bool
      case op
      when "==" then l == r
      when "!=" then l != r
      when "<"  then l < r
      when "<=" then l <= r
      when ">"  then l > r
      when ">=" then l >= r
      else           false
      end
    end

    @[AlwaysInline]
    private def compare_f64(l : Float64, op : String, r : Float64) : Bool
      case op
      when "==" then l == r
      when "!=" then l != r
      when "<"  then l < r
      when "<=" then l <= r
      when ">"  then l > r
      when ">=" then l >= r
      else           false
      end
    end

    @[AlwaysInline]
    private def param_to_value(val : Pathological::ParamValue) : Value
      case val
      when Int32 then val.to_i64
      else            val
      end
    end

    @[AlwaysInline]
    private def node_truthy?(node : Node) : Bool
      case v = node.value
      when Bool       then v
      when Nil        then false
      when SlabHandle then v.len > 0
      when Int64      then v != 0
      when Float64    then v != 0.0
      else                 true
      end
    end

    # Fast path for resolving a `PathExpression` directly on `item : Node` without
    # allocating a sub-navigator, `Array(PathSegment)`, or raising exceptions on misses.
    private def resolve_filter_node(item : Node, expr : Pathological::PathExpression, params : Indexable(Pathological::ParamValue)) : Node?
      if key = expr.single_key
        map = item.map? || return nil
        child = map[key]? || return nil
        return child.expired?(@now) ? nil : child
      end

      segs = expr.path_segments
      cur = item
      i = 0
      n = segs.size
      while i < n
        seg = segs.unsafe_fetch(i)
        case seg
        when Pathological::KeySegment
          map = cur.map? || return nil
          child = map[seg.key]? || return nil
          return nil if child.expired?(@now)
          cur = child
        when Pathological::ParamKeySegment
          map = cur.map? || return nil
          key = params[seg.slot].as?(String) || return nil
          child = map[key]? || return nil
          return nil if child.expired?(@now)
          cur = child
        when Pathological::IndexSegment
          list = cur.list? || return nil
          idx = seg.index < 0 ? list.size + seg.index : seg.index
          return nil if idx < 0 || idx >= list.size
          child = list.unsafe_fetch(idx)
          return nil if child.expired?(@now)
          cur = child
        when Pathological::ParamIndexSegment
          list = cur.list? || return nil
          pidx = Pathological::Plan.extract_index_param(params, seg.slot)
          idx = pidx < 0 ? list.size + pidx : pidx
          return nil if idx < 0 || idx >= list.size
          child = list.unsafe_fetch(idx)
          return nil if child.expired?(@now)
          cur = child
        else
          sub = TreeNavigator.new(cur, @now, @budget)
          begin
            sub.navigate(Pathological::Plan.from_segments(segs[i..-1]), params)
            return sub.current
          rescue Pathological::Error
            return nil
          end
        end
        i &+= 1
      end
      cur
    end

    private def eval_expr_value(item : Node, expr : Pathological::FilterExpression, params : Indexable(Pathological::ParamValue)) : Value
      case expr
      when Pathological::LiteralExpression
        param_to_value(expr.value)
      when Pathological::ParamExpression
        param_to_value(params[expr.slot])
      when Pathological::PathExpression
        resolve_filter_node(item, expr, params).try(&.to_value(@now))
      else
        nil
      end
    end

    private def compare_values(left : Value, op : String, right : Value) : Bool
      case op
      when "=="
        if (ln = to_num(left)) && (rn = to_num(right))
          ln == rn
        else
          left == right
        end
      when "!="
        if (ln = to_num(left)) && (rn = to_num(right))
          ln != rn
        else
          left != right
        end
      when "<", "<=", ">", ">="
        if (ln = to_num(left)) && (rn = to_num(right))
          case op
          when "<"  then ln < rn
          when "<=" then ln <= rn
          when ">"  then ln > rn
          when ">=" then ln >= rn
          else           false
          end
        elsif left.is_a?(String) && right.is_a?(String)
          case op
          when "<"  then left < right
          when "<=" then left <= right
          when ">"  then left > right
          when ">=" then left >= right
          else           false
          end
        else
          false
        end
      else
        false
      end
    end

    private def to_num(val : Value) : Float64?
      case val
      when Int64   then val.to_f64
      when Float64 then val
      else              nil
      end
    end

    private def truthy?(val) : Bool
      case val
      when Nil, false then false
      else                 true
      end
    end
  end
end
