require "spec"
require "file_utils"
require "../src/tremula-server"

private alias DiskLog = Tremula::Cluster::DiskLog
private alias Entry = Tremula::Cluster::Entry
private alias WriteId = Tremula::Cluster::WriteId

private def with_directory(& : String ->) : Nil
  directory = File.tempname("tremula", "journal")
  begin
    yield directory
  ensure
    FileUtils.rm_rf(directory)
  end
end

private def entry(seq : Int64, term : Int64 = 1_i64, text : String = "x", id : WriteId? = nil) : Entry
  Entry.new(seq, term, Time.utc(2030, 1, 1, nanosecond: seq.to_i), text.to_slice, id)
end

private def add(disk : DiskLog, slot : Int32, *seqs : Int32, term : Int64 = 1_i64, base : Int64? = 0_i64) : Nil
  seqs.each { |seq| disk.add(slot, entry(seq.to_i64, term)) { base } }
end

# What the next run of the node finds.
private def reopen(directory : String, & : Array(DiskLog::Leftover), DiskLog ->) : Nil
  disk = DiskLog.new(directory, "secret")
  begin
    yield disk.leftovers, disk
  ensure
    disk.close
  end
end

private def started(directory : String, sync : Bool = false) : DiskLog
  DiskLog.new(directory, "secret", sync).tap(&.start("n1~1"))
end

private def files(directory : String) : Array(String)
  Dir.children(directory).select(&.ends_with?(".log")).sort!
end

describe DiskLog do
  {false, true}.each do |sync|
    it "has what was committed, as it was (sync: #{sync})" do
      with_directory do |directory|
        disk = started(directory, sync)
        written = [
          entry(5_i64, 2_i64, "a\n\0"),
          entry(6_i64, 2_i64, "", WriteId.new("some session", 7_i64, 3_i64)),
          entry(7_i64, 3_i64, "y" * 3_000_000),
        ]
        written.each { |item| disk.add(3, item) { item.term == 2 ? 4_i64 : nil } }
        add(disk, 4, 1)
        disk.mark(3, 4_i64, 6_i64)
        disk.commit
        disk.close

        reopen(directory) do |leftovers, again|
          leftovers.map(&.slot).should eq [3, 4]
          leftovers[0].entries.should eq written
          leftovers[0].confirmed.should eq 6
          # The second one shows from the writes.
          leftovers[0].bases.should eq({2_i64 => 4_i64, 3_i64 => 6_i64})
          again.former_nodes.should eq Set{"n1~1"}
        end
      end
    end
  end

  it "tells what is safe if the machine fails" do
    with_directory do |directory|
      disk = started(directory, sync: true)
      synced = -> do
        found = Array({Int32, Int64, Int64}).new
        disk.sync { |slot, copy, seq| found << {slot, copy, seq} }
        found.sort!
      end
      synced.call.should be_empty
      add(disk, 0, 1, 2)
      add(disk, 1, 7)
      # That isn't enough.
      disk.commit
      synced.call.should eq [{0, 0, 2}, {1, 0, 7}]
      synced.call.should be_empty
      disk.reset(0)
      add(disk, 0, 1)
      disk.copy(0).should eq 1
      # A new file doesn't change what is missing.
      disk.rename("n1~2")
      add(disk, 1, 8)
      synced.call.should eq [{0, 1, 1}, {1, 0, 8}]
      disk.@file.not_nil!.close
      add(disk, 1, 9)
      synced.call.should be_empty
      disk.healthy?.should be_false
      disk.repair { add(disk, 1, 9) }.should be_true
      synced.call.should eq [{1, 0, 9}]
      disk.close
    end
  end

  it "leaves out what was safe already" do
    with_directory do |directory|
      disk = started(directory)
      add(disk, 0, 1, 2, 3)
      add(disk, 1, 1, 2)
      disk.mark(0, 2_i64, 2_i64)
      disk.mark(1, 2_i64, 2_i64)
      disk.commit
      disk.close
      reopen(directory) { |leftovers, _| leftovers.map { |leftover| {leftover.slot, leftover.entries.map(&.seq)} }.should eq [{0, [3_i64]}] }
    end
  end

  it "keeps the writes of different copies apart" do
    with_directory do |directory|
      disk = started(directory)
      add(disk, 0, 1, 2, 3)
      disk.reset(0)
      add(disk, 0, 3, 4, term: 2_i64, base: 2_i64)
      # This is only about the second one.
      disk.mark(0, 3_i64, 3_i64)
      disk.commit
      disk.close
      reopen(directory) do |leftovers, _|
        leftovers.map(&.entries.map { |item| {item.seq, item.term} }).should eq [[{1, 1}, {2, 1}, {3, 1}], [{4, 2}]]
      end
    end
  end

  it "deletes files once nobody needs them" do
    with_directory do |directory|
      disk = started(directory)
      big = "x" * 1_000_000
      20.times { |i| disk.add(0, entry(i + 1_i64, text: big)) { 0_i64 } }
      disk.commit
      files(directory).size.should eq 1
      disk.trim { false }
      files(directory).size.should eq 2
      add(disk, 0, 21)
      disk.reset(1)
      add(disk, 1, 1)
      disk.commit
      asked = Array({Int32, Int64?}).new
      disk.trim { |slot, last| asked << {slot, last}; false }
      asked.should eq [{0, 20_i64}]
      disk.reset(0)
      asked.clear
      disk.trim { |slot, last| asked << {slot, last}; true }
      # That copy is gone, so its numbers mean nothing any more.
      asked.should eq [{0, nil}]
      files(directory).size.should eq 1
      disk.close
      reopen(directory) do |leftovers, again|
        leftovers.map { |leftover| {leftover.slot, leftover.entries.map(&.seq)} }.should eq [{0, [21_i64]}, {1, [1_i64]}]
        again.start("n1~2")
        again.trim { |_, last| !last.nil? }
        files(directory).size.should eq 2
        again.trim { |_, last| last.nil? }
        files(directory).size.should eq 1
      end
    end
  end

  it "reads everything up to where a file is damaged" do
    with_directory do |directory|
      disk = started(directory)
      add(disk, 0, 1, 2, 3)
      disk.commit
      disk.close
      path = File.join(directory, files(directory)[0])
      whole = File.read(path).to_slice.dup
      header = whole.index!('\n'.ord.to_u8) + 1
      (0...whole.size).each do |size|
        File.write(path, whole[0, size])
        reopen(directory) do |leftovers, _|
          found = leftovers.flat_map(&.entries.map(&.seq))
          found.should eq (1_i64..3_i64).first(found.size)
          found.should be_empty if size < header
        end
      end
      # A flipped bit doesn't go unnoticed.
      (header...whole.size).step(7) do |index|
        broken = whole.dup
        broken[index] ^= 0x10
        File.write(path, broken)
        reopen(directory) do |leftovers, _|
          leftovers.sum(&.entries.size).should be < 3
          leftovers.each { |leftover| leftover.entries.each { |item| item.should eq entry(item.seq) } }
        end
      end
    end
  end

  it "goes on without a gap as another node" do
    with_directory do |directory|
      disk = DiskLog.new(directory, "secret")
      disk.start("a~1")
      add(disk, 1, 1, 2)
      disk.commit
      disk.rename("a~2")
      disk.reset(1)
      add(disk, 1, 1, 2, term: 2_i64)
      disk.commit
      disk.close
      reopen(directory) do |leftovers, again|
        leftovers.map { |leftover| {leftover.slot, leftover.entries.map(&.term)} }.should eq [{1, [1, 1]}, {1, [2, 2]}]
        again.former_nodes.should eq Set{"a~1", "a~2"}
      end
    end
  end

  it "belongs to one node of one cluster" do
    with_directory do |directory|
      disk = started(directory)
      expect_raises(DiskLog::Error, /used by another node/) { DiskLog.new(directory, "secret") }
      disk.close
      expect_raises(DiskLog::Error, /belongs to another cluster/) { DiskLog.new(directory, "other") }
      # Nothing was locked by that.
      reopen(directory) { }
      File.write(File.join(directory, "000000000009.log"), "something else\n")
      expect_raises(DiskLog::Error, /isn't a journal/) { DiskLog.new(directory, "secret") }
    end
  end

  it "goes on without the disk, and catches up later" do
    with_directory do |directory|
      disk = started(directory)
      add(disk, 0, 1)
      disk.commit
      disk.@file.not_nil!.close
      add(disk, 0, 2)
      disk.commit
      disk.healthy?.should be_false
      add(disk, 0, 3)
      disk.commit
      disk.repair { add(disk, 0, 2, 3) }.should be_true
      add(disk, 0, 4)
      disk.commit
      disk.close
      reopen(directory) { |leftovers, _| leftovers.flat_map(&.entries.map(&.seq)).should eq [1, 2, 3, 4] }
    end
  end

  it "can be opened by several nodes that start at the same time" do
    with_directory do |directory|
      results = Channel(Exception?).new
      50.times do |i|
        8.times do |node|
          Tremula::Cluster::Background.start do
            DiskLog.new("#{directory}/#{i}/a/b/c/#{node}", "secret").close
            results.send(nil)
          rescue ex
            results.send(ex)
          end
        end
      end
      400.times { results.receive.should be_nil }
      File.info("#{directory}/0/a/b/c/0").permissions.value.should eq 0o700
    end
  end

  it "leaves nothing if nothing is needed" do
    with_directory do |directory|
      disk = started(directory)
      add(disk, 0, 1)
      disk.commit
      disk.close(remove: true)
      files(directory).should be_empty
      # What it had is safe elsewhere.
      disk.commit
    end
  end

  it "isn't used after it was closed" do
    with_directory do |directory|
      disk = started(directory)
      add(disk, 0, 1)
      disk.close
      expect_raises(IO::Error) { disk.commit }
    end
  end
end
