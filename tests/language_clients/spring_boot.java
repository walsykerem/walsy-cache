// framework-shaped-only: NOT executed locally (Spring Boot framework unavailable).
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;

@SpringBootApplication
public class SpringBootClient implements CommandLineRunner {
    private final RestTemplate rest = new RestTemplate();

    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(SpringBootClient.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.run(args);
    }

    @Override
    public void run(String... args) {
        String addr = System.getenv().getOrDefault("WALSY_ADDR", "127.0.0.1:8123");
        String url = "http://" + addr + "/k/lang-spring-boot";

        HttpHeaders putHeaders = new HttpHeaders();
        putHeaders.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<String> put = rest.exchange(
            url,
            HttpMethod.PUT,
            new HttpEntity<>("{\"value\":\"spring-boot\"}", putHeaders),
            String.class
        );
        if (!put.getStatusCode().is2xxSuccessful()) {
            throw new IllegalStateException("put failed: " + put.getStatusCode().value());
        }

        ResponseEntity<String> get = rest.getForEntity(url, String.class);
        if (get.getStatusCode() != HttpStatus.OK) {
            throw new IllegalStateException("get failed: " + get.getStatusCode().value());
        }
        String etag = get.getHeaders().getFirst(HttpHeaders.ETAG);
        if (etag == null || etag.isEmpty()) {
            throw new IllegalStateException("missing etag");
        }

        HttpHeaders condHeaders = new HttpHeaders();
        condHeaders.set(HttpHeaders.IF_NONE_MATCH, etag);
        ResponseEntity<String> cond = rest.exchange(
            url,
            HttpMethod.GET,
            new HttpEntity<>(condHeaders),
            String.class
        );
        if (cond.getStatusCode() != HttpStatus.NOT_MODIFIED) {
            throw new IllegalStateException("conditional get failed: " + cond.getStatusCode().value());
        }
        System.out.println("spring boot ok");
    }
}
