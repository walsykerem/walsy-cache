# Erlang :inets/:httpc are stdlib; no project deps are used.
:inets.start()

addr = System.get_env("WALSY_ADDR", "127.0.0.1:8123")
[host, num] = String.split(addr, ":")
url = to_charlist("http://#{host}:#{num}/k/lang-elixir")
body = ~s({"value":"elixir"})

case :httpc.request(:put, {url, [{'Content-Type', 'application/json'}], 'application/json', body}, [], []) do
  {:ok, {{_, code, _}, _headers, _body}} when code >= 200 and code < 300 -> :ok
  other ->
    IO.puts(:stderr, "put failed: #{inspect(other)}")
    System.halt(1)
end

case :httpc.request(:get, {url, []}, [], []) do
  {:ok, {{_, 200, _}, headers, _body}} ->
    etag =
      Enum.find_value(headers, fn {name, value} ->
        if String.downcase(to_string(name)) == "etag", do: to_string(value), else: nil
      end)

    if is_nil(etag) or etag == "" do
      IO.puts(:stderr, "missing etag")
      System.halt(1)
    end

    case :httpc.request(:get, {url, [{'If-None-Match', to_charlist(etag)}]}, [], []) do
      {:ok, {{_, 304, _}, _headers, _body}} -> IO.puts("elixir ok")
      other ->
        IO.puts(:stderr, "conditional get failed: #{inspect(other)}")
        System.halt(1)
    end

  other ->
    IO.puts(:stderr, "get failed: #{inspect(other)}")
    System.halt(1)
end
