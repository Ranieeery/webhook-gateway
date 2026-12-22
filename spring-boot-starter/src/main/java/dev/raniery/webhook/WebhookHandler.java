package dev.raniery.webhook;

/**
 * Processes the events delivered by the gateway. Declare one bean of this type.
 *
 * <p>The call runs inside a transaction that also records the event ID, so the database
 * changes made here happen exactly once, no matter how many times the event is delivered.
 * If this method throws, everything is rolled back and the gateway sends the event again.
 *
 * <p>Only the database is covered. An email or a call to another API may be repeated when
 * the transaction fails after it, so pass {@link WebhookEvent#id()} as an idempotency key.
 * Work moved to another thread leaves the transaction.
 */
@FunctionalInterface
public interface WebhookHandler {

    void handle(WebhookEvent event);
}
