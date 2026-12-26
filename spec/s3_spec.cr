require "http/server"
require "xml"
require "./cluster_helper"

# Enough of S3 to run a cluster on, including pages, failures, and lost replies.
private class FakeS3
  PAGE = 7

  getter objects = Hash(String, Bytes).new
  getter lost_replies = 0
  # One of so many uploads succeeds, but looks like it failed.
  property lose_every : Int32? = nil
  @uploads = 0
  @mutex = Mutex.new

  def initialize
    @server = HTTP::Server.new { |context| @mutex.synchronize { handle(context.request, context.response) } }
    @address = @server.bind_tcp("127.0.0.1", 0)
    spawn { @server.listen }
  end

  def url : String
    "http://#{@address}"
  end

  def close : Nil
    @server.close
  end

  private def handle(request : HTTP::Request, response : HTTP::Server::Response) : Nil
    body = request.body.try(&.getb_to_end) || Bytes.empty
    return response.respond_with_status(403) unless request.headers["Authorization"]?.try(&.includes?("Credential=spec-key/"))
    _, bucket, key = URI.decode(request.path).split('/', 3) + (request.path.count('/') < 2 ? [""] : [] of String)
    return response.respond_with_status(404) unless bucket == "hive"

    case request.method
    when "PUT"  then put(key, body, request, response)
    when "GET"  then key.empty? ? list(request.query_params, response) : get(key, request, response)
    when "POST" then delete(body, response)
    else             response.respond_with_status(405)
    end
  end

  private def put(key : String, body : Bytes, request : HTTP::Request, response : HTTP::Server::Response) : Nil
    if request.headers["If-None-Match"]? == "*" && @objects.has_key?(key)
      response.status_code = 412
      return
    end
    @objects[key] = body
    @uploads += 1
    if (every = @lose_every) && @uploads % every == 0
      @lost_replies += 1
      response.status_code = 503
    end
  end

  private def get(key : String, request : HTTP::Request, response : HTTP::Server::Response) : Nil
    object = @objects[key]?
    return response.respond_with_status(404) unless object
    if range = request.headers["Range"]?
      first, last = range.lchop("bytes=").split('-').map(&.to_i64)
      response.status_code = 206
      object = object[first.to_i, Math.min(last - first + 1, object.size - first).to_i]
    end
    response.content_length = object.size
    response.write(object)
  end

  private def list(params : URI::Params, response : HTTP::Server::Response) : Nil
    prefix = params["prefix"]? || ""
    after = params["continuation-token"]? || ""
    keys = @objects.keys.select { |key| key.starts_with?(prefix) && key > after }.sort!
    page = keys.first(PAGE)
    response.print(XML.build do |xml|
      xml.element("ListBucketResult") do
        xml.element("IsTruncated") { xml.text((keys.size > page.size).to_s) }
        xml.element("NextContinuationToken") { xml.text(page.last) } if keys.size > page.size
        page.each { |key| xml.element("Contents") { xml.element("Key") { xml.text(key) } } }
      end
    end)
  end

  private def delete(body : Bytes, response : HTTP::Server::Response) : Nil
    XML.parse(String.new(body)).xpath_nodes("//*[local-name()='Key']").each { |node| @objects.delete(node.content) }
    response.print("<DeleteResult/>")
  end
end

private def with_s3(&)
  s3 = FakeS3.new
  settings = {"AWS_ENDPOINT_URL_S3" => s3.url, "AWS_ACCESS_KEY_ID" => "spec-key", "AWS_SECRET_ACCESS_KEY" => "spec-secret"}
  before = settings.keys.to_h { |name| {name, ENV[name]?} }
  settings.each { |name, value| ENV[name] = value }
  begin
    yield s3
  ensure
    before.each { |name, value| ENV[name] = value }
    s3.close
  end
end

describe "S3" do
  it "has everything a cluster needs from an object store" do
    with_s3 do
      storage = TaskHive::Storage::ObjectStorage.open("s3://hive/some/prefix")
      names = Array.new(20) { |i| "log/#{i.to_s.rjust(2, '0')}" }
      names.each { |name| storage.create(name, name.to_slice, head: 3).should be_true }
      storage.create(names[3], "other".to_slice).should be_false
      storage.get?(names[3]).should eq names[3].to_slice
      storage.get?("nothing").should be_nil
      storage.head?(names[3], 100).should eq "log".to_slice
      storage.head?("nothing", 100).should be_nil
      storage.list("log/").should eq names
      storage.delete(names.first(15))
      storage.list("").should eq names.last(5)
    end
  end

  it "carries a cluster, even if replies to uploads get lost" do
    with_s3 do |s3|
      s3.lose_every = 3
      with_cluster do |cluster|
        start = -> do
          server = TaskHive::Server.new(
            port: 0, storage: TaskHive::Storage::ObjectStorage.open("s3://hive/cluster"), workers: 2,
            settings: cluster.settings.tap { |settings| settings.lease_ttl = 3.seconds }
          )
          spawn server.start
          cluster.servers << server
          eventually(15.seconds) { server.cluster.not_nil!.ready? }
          TaskHive::Client.new("127.0.0.1", server.port.not_nil!)
        end
        client = start.call
        30.times { |i| client.incr("counter", consistency: i % 3 == 0 ? "durable" : "eventual").should eq i + 1 }
        client.save.should eq 16
        client.incr("counter", consistency: "durable").should eq 31
        client.close
        cluster.servers[0].abort

        client = start.call
        # The lease of the first node has to end.
        eventually(15.seconds) do
          client.get("counter") == 31_i64
        rescue ex : TaskHive::ClientError
          ex.code.should eq "TRYAGAIN"
          false
        end
        client.incr("counter", consistency: "durable").should eq 32
        client.close
        s3.lost_replies.should be > 5
      end
    end
  end
end
