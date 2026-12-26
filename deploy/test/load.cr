# Writes to a cluster while something happens to it, and checks afterwards that nothing is missing.
#
#   load HOST[:PORT] SECONDS [TOKEN]       LOAD_TLS=1 to connect with TLS
#                                          LOAD_LIMIT_MS=N to fail if a write takes longer
require "../../src/taskhive"

host, _, port = ARGV[0].partition(':')
seconds = ARGV[1].to_i
token = ARGV[2]?
tls = ENV.has_key?("LOAD_TLS")

CLIENTS = 16
seeds = [{host, port.to_i? || 7420}]
run = Random::Secure.hex(4)
deadline = Time.instant + seconds.seconds
longest = Array(Time::Span).new(CLIENTS, Time::Span.zero)
confirmed = Array(Int64).new(CLIENTS, 0_i64)
failures = Array(String).new
done = Channel(Nil).new

CLIENTS.times do |i|
  spawn do
    client = TaskHive::ClusterClient.new(seeds, token, tls)
    while Time.instant < deadline
      started = Time.instant
      begin
        client.incr("load-#{run}-#{i}", consistency: "durable")
        confirmed[i] += 1
      rescue ex
        failures << "#{Time.utc}: #{ex.message}"
        sleep 100.milliseconds
      end
      took = Time.instant - started
      longest[i] = Math.max(longest[i], took)
      puts "#{(Time.utc - took).to_s("%T.%L")} client #{i} waited for #{took.total_milliseconds.round.to_i} ms" if took > 500.milliseconds
    end
    client.close
    done.send(nil)
  end
end
CLIENTS.times { done.receive }

client = TaskHive::ClusterClient.new(seeds, token, tls)
stored = Array.new(CLIENTS) { |i| client.get("load-#{run}-#{i}", consistency: "primary").as?(Int64) || 0_i64 }
client.close
puts "#{confirmed.sum} writes confirmed, #{stored.sum} stored, #{failures.size} failed, the longest took #{longest.max.total_milliseconds.round.to_i} ms"
failures.first(5).each { |failure| puts failure }
# A failed write may have been stored after all, but a confirmed one has to be.
CLIENTS.times do |i|
  next if confirmed[i] <= stored[i] && stored[i] <= confirmed[i] + failures.size
  puts "Counter #{i} should be #{confirmed[i]}, but is #{stored[i]}"
  exit 1
end
exit 1 unless failures.empty? && longest.max.total_milliseconds <= (ENV["LOAD_LIMIT_MS"]?.try(&.to_i) || Int32::MAX)
