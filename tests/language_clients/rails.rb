# framework-shaped-only: NOT executed locally (Rails framework unavailable).
# Route: get "/cache-check", to: "cache_check#show"
require "net/http"
require "json"

class CacheCheckController < ApplicationController
  def show
    addr = ENV.fetch("WALSY_ADDR", "127.0.0.1:8123")
    host, num = addr.split(":")
    num = num.to_i
    uri = URI("http://#{host}:#{num}/k/lang-rails")

    put_req = Net::HTTP::Put.new(uri)
    put_req["Content-Type"] = "application/json"
    put_req.body = JSON.generate("value" => "rails")
    put_res = Net::HTTP.start(host, num) { |http| http.request(put_req) }
    raise "put failed: #{put_res.code}" unless put_res.code.to_i / 100 == 2

    get_res = Net::HTTP.start(host, num) { |http| http.request(Net::HTTP::Get.new(uri)) }
    raise "get failed: #{get_res.code}" unless get_res.code.to_i == 200
    etag = get_res["ETag"]
    raise "missing etag" if etag.nil? || etag.empty?

    cond_req = Net::HTTP::Get.new(uri)
    cond_req["If-None-Match"] = etag
    cond_res = Net::HTTP.start(host, num) { |http| http.request(cond_req) }
    raise "conditional get failed: #{cond_res.code}" unless cond_res.code.to_i == 304

    render plain: "rails ok\n"
  end
end
