-- Lua stdlib has no HTTP client; the system curl CLI supplies the transport.
local addr = os.getenv("WALSY_ADDR") or "127.0.0.1:8123"
local url = "http://" .. addr .. "/k/lang-lua"

local function run(args)
  local handle = assert(io.popen(args, "r"))
  local output = handle:read("*a")
  local ok = handle:close()
  return output, ok
end

local put, ok = run(string.format(
  "curl -sS -i -X PUT -H 'Content-Type: application/json' --data '{\"value\":\"lua\"}' %s",
  url
))
local put_status = tonumber(put:match("HTTP/%d+%.%d+ (%d+)"))
if not ok or not put_status or put_status < 200 or put_status >= 300 then
  io.stderr:write("put failed: " .. tostring(put_status) .. "\n")
  os.exit(1)
end

local get = run("curl -sS -i " .. url)
local get_status = tonumber(get:match("HTTP/%d+%.%d+ (%d+)"))
local etag = get:match("[Ee][Tt][Aa][Gg]: ([^\r\n]+)")
if get_status ~= 200 or not etag then
  io.stderr:write("get failed: " .. tostring(get_status) .. "\n")
  os.exit(1)
end

local conditional = run(string.format(
  "curl -sS -i -H 'If-None-Match: %s' %s",
  etag:gsub("'", "'\\''"),
  url
))
local conditional_status = tonumber(conditional:match("HTTP/%d+%.%d+ (%d+)"))
if conditional_status ~= 304 then
  io.stderr:write("conditional get failed: " .. tostring(conditional_status) .. "\n")
  os.exit(1)
end

print("lua ok")
