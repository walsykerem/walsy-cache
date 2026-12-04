using System;
using System.Net.Http;
using System.Text;

var url = "http://" + (Environment.GetEnvironmentVariable("WALSY_ADDR") ?? "127.0.0.1:8123") + "/k/lang-csharp";
using var client = new HttpClient();

var put = await client.PutAsync(url, new StringContent("{\"value\":\"csharp\"}", Encoding.UTF8, "application/json"));
if ((int)put.StatusCode / 100 != 2) throw new Exception("put failed: " + (int)put.StatusCode);

var get = await client.GetAsync(url);
if ((int)get.StatusCode != 200) throw new Exception("get failed: " + (int)get.StatusCode);
var etag = get.Headers.ETag?.Tag;
if (string.IsNullOrEmpty(etag)) throw new Exception("missing etag");

using var condRequest = new HttpRequestMessage(HttpMethod.Get, url);
// The literal header name keeps the conditional intent obvious to any reader.
condRequest.Headers.TryAddWithoutValidation("If-None-Match", etag);
var cond = await client.SendAsync(condRequest);
if ((int)cond.StatusCode != 304) throw new Exception("conditional get failed: " + (int)cond.StatusCode);

Console.WriteLine("csharp ok");
