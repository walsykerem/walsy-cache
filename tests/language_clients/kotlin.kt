import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

fun main() {
    val client = HttpClient.newHttpClient()
    val addr = System.getenv("WALSY_ADDR") ?: "127.0.0.1:8123"
    val url = "http://$addr/k/lang-kotlin"

    val put = client.send(
        HttpRequest.newBuilder(URI.create(url))
            .header("Content-Type", "application/json")
            .PUT(HttpRequest.BodyPublishers.ofString("""{"value":"kotlin"}"""))
            .build(),
        HttpResponse.BodyHandlers.ofString()
    )
    if (put.statusCode() / 100 != 2) throw RuntimeException("put failed: ${put.statusCode()}")

    val got = client.send(HttpRequest.newBuilder(URI.create(url)).GET().build(), HttpResponse.BodyHandlers.ofString())
    if (got.statusCode() != 200) throw RuntimeException("get failed: ${got.statusCode()}")
    val etag = got.headers().firstValue("ETag").orElseThrow()
    if (etag.isEmpty()) throw RuntimeException("missing etag")

    val cond = client.send(
        HttpRequest.newBuilder(URI.create(url)).header("If-None-Match", etag).GET().build(),
        HttpResponse.BodyHandlers.ofString()
    )
    if (cond.statusCode() != 304) throw RuntimeException("conditional get failed: ${cond.statusCode()}")

    println("kotlin ok")
}
