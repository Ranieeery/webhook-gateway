package dev.raniery.webhook;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Component;

/** An application using the starter with JPA, as most consumers would. */
@SpringBootApplication
class ShopApplication {

    @Entity
    static class Payment {

        @Id
        String id;

        protected Payment() {
        }

        Payment(String id) {
            this.id = id;
        }
    }

    @Component
    static class PaymentHandler implements WebhookHandler {

        final AtomicInteger calls = new AtomicInteger();
        volatile int failures;
        private final Payments payments;

        PaymentHandler(Payments payments) {
            this.payments = payments;
        }

        /** Each call that commits leaves one row, so the rows count the effects. */
        @Override
        public void handle(WebhookEvent event) {
            int call = calls.incrementAndGet();
            payments.saveAndFlush(new Payment(event.bodyAsString() + "#" + call));
            if (failures > 0) {
                failures--;
                throw new IllegalStateException("simulated failure after writing");
            }
        }
    }

    static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}

// Spring Data does not scan nested repositories.
interface Payments extends JpaRepository<ShopApplication.Payment, String> {
}
