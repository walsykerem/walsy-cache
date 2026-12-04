import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

object Main {
  def main(args: Array[String]): Unit = {
    val client = HttpClient.newHttpClient()
    val addr = sys.env.getOrElse("WALSY_ADDR", "127.0.0.1:8123")
    val url = s"http://$addr/k/lang-scala"

    val put = client.send(
      HttpRequest.newBuilder(URI.create(url))
        .header("Content-Type", "application/json")
        .PUT(HttpRequest.BodyPublishers.ofString("""{"value":"scala"}"""))
        .build(),
      HttpResponse.BodyHandlers.ofString()
    )
    if (put.statusCode() / 100 != 2) throw new RuntimeException(s"put failed: ${put.statusCode()}")

    val got = client.send(
      HttpRequest.newBuilder(URI.create(url)).GET().build(),
      HttpResponse.BodyHandlers.ofString()
    )
    if (got.statusCode() != 200) throw new RuntimeException(s"get failed: ${got.statusCode()}")
    val etag = got.headers().firstValue("ETag").orElseThrow()
    if (etag.isEmpty) throw new RuntimeException("missing etag")

    val cond = client.send(
      HttpRequest.newBuilder(URI.create(url)).header("If-None-Match", etag).GET().build(),
      HttpResponse.BodyHandlers.ofString()
    )
    if (cond.statusCode() != 304) throw new RuntimeException(s"conditional get failed: ${cond.statusCode()}")

    println("scala ok")
  }
}
