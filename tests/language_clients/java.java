import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

class Main {
    public static void main(String[] args) throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        String base = "http://" + System.getenv().getOrDefault("WALSY_ADDR", "127.0.0.1:8123") + "/k/lang-java";

        HttpRequest put = HttpRequest.newBuilder(URI.create(base))
            .header("Content-Type", "application/json")
            .PUT(HttpRequest.BodyPublishers.ofString("{\"value\":\"java\"}"))
            .build();
        HttpResponse<String> putRes = client.send(put, HttpResponse.BodyHandlers.ofString());
        if (putRes.statusCode() / 100 != 2) throw new RuntimeException("put failed: " + putRes.statusCode());

        HttpRequest get = HttpRequest.newBuilder(URI.create(base)).GET().build();
        HttpResponse<String> getRes = client.send(get, HttpResponse.BodyHandlers.ofString());
        if (getRes.statusCode() != 200) throw new RuntimeException("get failed: " + getRes.statusCode());
        String etag = getRes.headers().firstValue("ETag").orElseThrow();
        if (etag.isEmpty()) throw new RuntimeException("missing etag");

        HttpRequest cond = HttpRequest.newBuilder(URI.create(base))
            .header("If-None-Match", etag)
            .GET()
            .build();
        HttpResponse<String> condRes = client.send(cond, HttpResponse.BodyHandlers.ofString());
        if (condRes.statusCode() != 304) throw new RuntimeException("conditional get failed: " + condRes.statusCode());

        System.out.println("java ok");
    }
}
