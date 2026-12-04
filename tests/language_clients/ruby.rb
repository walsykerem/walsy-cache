require "net/http"
require "json"

addr = ENV.fetch("WALSY_ADDR", "127.0.0.1:8123")
host, num = addr.split(":")
num = num.to_i
path = "/k/lang-ruby"

put_uri = URI("http://#{host}:#{num}#{path}")
put_req = Net::HTTP::Put.new(put_uri)
put_req["Content-Type"] = "application/json"
put_req.body = JSON.generate("value" => "ruby")
put_res = Net::HTTP.start(host, num) { |http| http.request(put_req) }
unless put_res.code.to_i / 100 == 2
  STDERR.puts "put failed: #{put_res.code}"
  exit 1
end

get_req = Net::HTTP::Get.new(put_uri)
get_res = Net::HTTP.start(host, num) { |http| http.request(get_req) }
unless get_res.code.to_i == 200
  STDERR.puts "get failed: #{get_res.code}"
  exit 1
end
etag = get_res["ETag"]
if etag.nil? || etag.empty?
  STDERR.puts "missing etag"
  exit 1
end

cond_req = Net::HTTP::Get.new(put_uri)
cond_req["If-None-Match"] = etag
cond_res = Net::HTTP.start(host, num) { |http| http.request(cond_req) }
unless cond_res.code.to_i == 304
  STDERR.puts "conditional get failed: #{cond_res.code}"
  exit 1
end

puts "ruby ok"
