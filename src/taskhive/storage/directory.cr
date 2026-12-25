module TaskHive
  module Storage
    # Creates a directory and those it is in, even if others do the same at the same time. Nodes
    # that are started together often have some of them in common.
    def self.make_directory(path : String, mode : Int32 = 0o777) : Nil
      # If another one makes a part of it in between, that fails, but there is less to do then.
      Path[path].parts.size.times do
        return Dir.mkdir_p(path, mode)
      rescue File::AlreadyExistsError
      end
      Dir.mkdir_p(path, mode)
    end
  end
end
