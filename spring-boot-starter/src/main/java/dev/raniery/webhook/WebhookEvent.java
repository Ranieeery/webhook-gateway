package dev.raniery.webhook;

import java.nio.charset.StandardCharsets;

/**
 * An authenticated event.
 *
 * @param id          identifies the event and is the same in every delivery of it
 * @param contentType as sent by the provider
 * @param body        the provider's original bytes
 */
public record WebhookEvent(String id, String contentType, byte[] body) {

    public String bodyAsString() {
        return new String(body, StandardCharsets.UTF_8);
    }

    /** Leaves the body out, because payment events hold personal data. */
    @Override
    public String toString() {
        return "WebhookEvent[id=" + id + ", contentType=" + contentType + ", bytes=" + body.length + "]";
    }
}
