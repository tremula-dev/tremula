# Taking back what was done to a hash or a set, so that the order of everything in it is as before.
#
# Hash keeps its entries in an array, and a deleted one leaves a gap there until the array is full. So whatever was
# deleted can go back to where it was, as long as nobody has closed the gaps. This needs to know how Hash works inside,
# which `spec/keep_order_spec.cr` compares with rebuilding it.
class Hash(K, V)
  # :nodoc:
  # Where a key is among the entries.
  def tremula_place?(key : K) : Int32?
    find_entry_with_index(key).try(&.[1])
  end

  # :nodoc:
  # Puts back what was deleted from this place, before anything has closed the gap.
  def tremula_restore(place : Int32, key : K, value : V) : Nil
    hash = key_hash(key)
    set_entry(place, Entry(K, V).new(hash, key, value))
    @size += 1
    @deleted_count -= 1
    @first = place if place < @first
    return if @indices.null?
    index = fit_in_indices(hash)
    until get_index(index) == -1
      index = next_index(index)
    end
    set_index(index, place)
  end

  # :nodoc:
  # Deletes what was added last, without leaving a gap.
  def tremula_take_last(key : K) : Nil
    place = tremula_place?(key) || return
    unless place == entries_size - 1
      delete(key)
      return
    end
    delete_index(index_for_entry_index(place)) unless @indices.null?
    delete_entry(place)
    @size -= 1
    @first = @deleted_count if @size == 0
  end

  # :nodoc:
  # How many can be added before gaps are closed.
  def tremula_room : Int32
    @entries.null? ? 0 : entries_capacity - entries_size
  end

  # :nodoc:
  # Makes sure that there is some of it, which closes all gaps there are.
  def tremula_make_room : Nil
    resize if !@entries.null? && tremula_room <= entries_capacity // 16
  end
end
