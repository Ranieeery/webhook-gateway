package dev.raniery.webhook;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.function.Predicate;

import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Runs the real gateway, in Go, against an application that uses the starter. Set GATEWAY_IMAGE
 * to an image already built, which is much faster: this build has no cache.
 */
class GatewayEndToEndTest {

    static final String TOKEN = "end-to-end-test-token";

    final HttpClient http = HttpClient.newHttpClient();
    final JsonMapper json = new JsonMapper();
    String admin;

    @Test
    void retriesUntilProcessedAndIgnoresAReplay() throws Exception {
        int port;
        try (ServerSocket free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }
        Testcontainers.exposeHostPorts(port);

        try (Network network = Network.newNetwork();
                PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine")
                        .withNetwork(network).withNetworkAliases("postgres");
                GenericContainer<?> gateway = new GenericContainer<>(image())
                        .withNetwork(network)
                        .withEnv("DATABASE_URL", "postgres://test:test@postgres:5432/test?sslmode=disable")
                        .withEnv("MASTER_KEY", "ZGV2ZWxvcG1lbnQta2V5LW5vdC1mb3ItcHJvZHVjdC4=")
                        .withEnv("ADMIN_TOKEN", TOKEN)
                        .withEnv("RETRY_BASE", "200ms")
                        .withEnv("ALLOW_PRIVATE_DESTINATIONS", "true")
                        .withExposedPorts(8080, 8081)
                        .waitingFor(Wait.forHealthcheck())) {
            postgres.start();
            gateway.start();
            String host = "http://" + gateway.getHost() + ":";
            admin = host + gateway.getMappedPort(8081);

            JsonNode source = call("POST", "/v1/sources", "{\"name\": \"shop\"}");
            JsonNode destination = call("POST", "/v1/destinations", """
                    {"source_id": "%s", "url": "http://host.testcontainers.internal:%d/webhooks"}"""
                    .formatted(source.get("id").asString(), port));

            // Both applications share the database only to keep the test small.
            try (ConfigurableApplicationContext shop = new SpringApplicationBuilder(ShopApplication.class).run(
                    "--server.port=" + port,
                    "--webhook.secrets=" + destination.get("secret").asString(),
                    "--spring.datasource.url=" + postgres.getJdbcUrl(),
                    "--spring.datasource.username=test", "--spring.datasource.password=test",
                    "--spring.jpa.hibernate.ddl-auto=create",
                    "--spring.sql.init.mode=always",
                    "--spring.sql.init.schema-locations=classpath:dev/raniery/webhook/schema.sql")) {
                var handler = shop.getBean(ShopApplication.PaymentHandler.class);
                var payments = shop.getBean(Payments.class);
                handler.failures = 2;

                String eventId = sendAsProvider(host + gateway.getMappedPort(8080), source);
                JsonNode delivery = waitForDelivery(eventId, d -> d.get("status").asString().equals("delivered"));
                assertThat(delivery.get("attempts").valueStream().map(a -> a.get("status_code").asInt()))
                        .containsExactly(500, 500, 200);
                assertThat(payments.findAll()).extracting(p -> p.id).containsExactly("{\"total\": \"R$ 10 ção\"}#3");

                call("POST", "/v1/deliveries/" + delivery.get("id").asString() + "/replay", "");
                waitForDelivery(eventId, d -> d.get("attempts").size() == 4
                        && d.get("status").asString().equals("delivered"));
                assertThat(handler.calls).as("the replay is acknowledged without running the handler").hasValue(3);
                assertThat(payments.count()).isEqualTo(1);
            }
        }
    }

    static Future<String> image() {
        String built = System.getenv("GATEWAY_IMAGE");
        return built != null ? CompletableFuture.completedFuture(built)
                : new ImageFromDockerfile().withDockerfile(Path.of("../Dockerfile").toAbsolutePath().normalize());
    }

    String sendAsProvider(String gateway, JsonNode source) throws Exception {
        String body = "{\"total\": \"R$ 10 ção\"}";
        String timestamp = String.valueOf(Instant.now().getEpochSecond());
        var key = WebhookSignature.parse(source.get("secret").asString());
        HttpResponse<String> response = http.send(
                HttpRequest.newBuilder(URI.create(gateway + source.get("path").asString()))
                        .header("webhook-id", "provider-event-1")
                        .header("webhook-timestamp", timestamp)
                        .header("webhook-signature",
                                WebhookSignature.sign(key, "provider-event-1", timestamp, ShopApplication.bytes(body)))
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return json.readTree(response.body()).get("event_id").asString();
    }

    JsonNode waitForDelivery(String eventId, Predicate<JsonNode> done) throws Exception {
        JsonNode delivery = null;
        for (Instant end = Instant.now().plus(Duration.ofSeconds(20)); Instant.now().isBefore(end); Thread.sleep(50)) {
            delivery = call("GET", "/v1/events/" + eventId, "").get("deliveries").get(0);
            if (done.test(delivery)) {
                return delivery;
            }
        }
        throw new AssertionError("timed out, last state: " + delivery);
    }

    JsonNode call(String method, String path, String body) throws Exception {
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(admin + path))
                .header("Authorization", "Bearer " + TOKEN)
                .method(method, HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isBetween(200, 299);
        return json.readTree(response.body());
    }
}
