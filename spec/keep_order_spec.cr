require "spec"
require "../src/tremula/keep_order"

describe "taking back what was done to a Hash" do
  it "leaves everything where it was, as rebuilding it would" do
    random = Random.new(11)
    400.times do |round|
      size = {3, 12, 40, 700}.sample(random)
      hash = Hash(Int32, Int32).new
      size.times { |i| hash[i] = i }
      (size // 3).times { hash.delete(random.rand(size)) }
      40.times do |turn|
        before = hash.to_a
        hash.tremula_make_room
        hash.to_a.should eq before
        undo = Array(Proc(Nil)).new
        random.rand(1..12).times do
          key = random.rand(size * 2)
          if place = hash.tremula_place?(key)
            value = hash.delete(key).not_nil!
            undo << -> { hash.tremula_restore(place, key, value) }
          elsif hash.tremula_room > 0
            hash[key] = round
            undo << -> { hash.tremula_take_last(key) }
          end
          hash.size.should eq hash.to_a.size
        end
        next if turn % 4 == 0 # Keep this.
        undo.reverse_each(&.call)
        hash.to_a.should eq before
        before.each { |key, value| hash[key]?.should eq value }
        (size * 2).times { |key| hash.has_key?(key).should eq before.any? { |entry| entry[0] == key } } if turn == 1
        before.to_h.should eq hash
      end
    end
  end

  it "leaves no gap for what was added last" do
    hash = Hash(Int32, Int32).new
    100.times { |i| hash[i] = i }
    room = hash.tremula_room
    1_000.times { |i| hash[1_000 + i] = i; hash.tremula_take_last(1_000 + i) }
    hash.tremula_room.should eq room
    hash.keys.should eq (0...100).to_a
  end
end
