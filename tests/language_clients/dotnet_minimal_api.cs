#:sdk Microsoft.NET.Sdk.Web
// framework-shaped-only: minimal API host is present but no endpoint is served.
using System.Net;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddHttpClient();
var app = builder.Build();

var http = app.Services.GetRequiredService<IHttpClientFactory>().CreateClient();
var addr = Environment.GetEnvironmentVariable("WALSY_ADDR") ?? "127.0.0.1:8123";
var url = $"http://{addr}/k/lang-dotnet-minimal-api";

using var putContent = new StringContent("{\"value\":\"dotnet-minimal-api\"}", System.Text.Encoding.UTF8, "application/json");
using var put = await http.PutAsync(url, putContent);
if ((int)put.StatusCode / 100 != 2) throw new Exception($"put failed: {(int)put.StatusCode}");

using var get = await http.GetAsync(url);
if (get.StatusCode != HttpStatusCode.OK) throw new Exception($"get failed: {(int)get.StatusCode}");
var etag = get.Headers.ETag?.Tag;
if (string.IsNullOrEmpty(etag)) throw new Exception("missing etag");

using var condRequest = new HttpRequestMessage(HttpMethod.Get, url);
condRequest.Headers.TryAddWithoutValidation("If-None-Match", etag);
using var cond = await http.SendAsync(condRequest);
if ((int)cond.StatusCode != 304) throw new Exception($"conditional get failed: {(int)cond.StatusCode}");
Console.WriteLine("dotnet minimal api ok");
