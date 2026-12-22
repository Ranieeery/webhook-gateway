package dev.raniery.webhook;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "webhook.secrets=" + WebhookSignatureTest.SECRET,
        "webhook.max-body-size=1KB",
        "spring.sql.init.mode=always",
        "spring.sql.init.schema-locations=classpath:dev/raniery/webhook/schema.sql",
        "spring.jpa.hibernate.ddl-auto=create"
})
class WebhookEndpointTest {

    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        postgres.start();
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired ShopApplication.PaymentHandler handler;
    @Autowired Payments payments;
    @Autowired JdbcClient jdbc;
    @Value("${local.server.port}") int port;

    final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void reset() {
        handler.calls.set(0);
        handler.failures = 0;
        payments.deleteAll();
        jdbc.sql("DELETE FROM webhook_inbox").update();
    }

    CompletableFuture<Integer> send(String id, String body, String secret) {
        String timestamp = String.valueOf(Instant.now().getEpochSecond());
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/webhooks"))
                .header("webhook-id", id)
                .header("webhook-timestamp", timestamp)
                .header("webhook-signature", WebhookSignature.sign(
                        WebhookSignature.parse(secret), id, timestamp, ShopApplication.bytes(body)))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.sendAsync(request, HttpResponse.BodyHandlers.discarding()).thenApply(HttpResponse::statusCode);
    }

    int send(String id, String body) {
        return send(id, body, WebhookSignatureTest.SECRET).join();
    }

    @Test
    void processesARepeatedEventOnce() {
        assertThat(send("evt_1", "a")).isEqualTo(200);
        assertThat(send("evt_1", "a")).isEqualTo(200);
        assertThat(send("evt_2", "b")).isEqualTo(200);
        assertThat(handler.calls).hasValue(2);
        assertThat(payments.count()).isEqualTo(2);
    }

    @Test
    void processesSimultaneousDeliveriesOnce() {
        var responses = IntStream.range(0, 20)
                .mapToObj(i -> send("evt_1", "a", WebhookSignatureTest.SECRET)).toList();
        assertThat(responses).allSatisfy(r -> assertThat(r.join()).isEqualTo(200));
        assertThat(handler.calls).hasValue(1);
        assertThat(payments.count()).isEqualTo(1);
    }

    @Test
    void aFailureUndoesEverythingAndAllowsARetry() {
        handler.failures = 1;
        assertThat(send("evt_1", "a")).isEqualTo(500);
        assertThat(payments.count()).as("JPA write rolled back").isZero();
        assertThat(jdbc.sql("SELECT count(*) FROM webhook_inbox").query(Long.class).single()).isZero();

        assertThat(send("evt_1", "a")).isEqualTo(200);
        assertThat(payments.count()).isEqualTo(1);
    }

    @Test
    void refusesForgedAndOversizedRequests() {
        assertThat(send("evt_1", "a", WebhookSignatureTest.OTHER_SECRET).join()).isEqualTo(401);
        assertThat(send("evt_1", "x".repeat(1025))).isEqualTo(413);
        assertThat(handler.calls).hasValue(0);
    }
}
