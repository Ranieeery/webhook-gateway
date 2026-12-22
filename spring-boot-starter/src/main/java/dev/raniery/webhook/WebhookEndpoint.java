package dev.raniery.webhook;

import java.io.IOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/** Any answer other than 200 makes the gateway send the event again later. */
final class WebhookEndpoint {

    private static final Logger log = LoggerFactory.getLogger(WebhookEndpoint.class);

    private final WebhookSignature signature;
    private final WebhookInbox inbox;
    private final int maxBodyBytes;

    WebhookEndpoint(WebhookSignature signature, WebhookInbox inbox, int maxBodyBytes) {
        this.signature = signature;
        this.inbox = inbox;
        this.maxBodyBytes = maxBodyBytes;
    }

    ServerResponse receive(ServerRequest request) throws IOException {
        byte[] body = request.servletRequest().getInputStream().readNBytes(maxBodyBytes + 1);
        if (body.length > maxBodyBytes) {
            return ServerResponse.status(HttpStatus.CONTENT_TOO_LARGE).build();
        }
        ServerRequest.Headers headers = request.headers();
        String id = headers.firstHeader("webhook-id");
        if (!signature.isValid(id, headers.firstHeader("webhook-timestamp"),
                headers.firstHeader("webhook-signature"), body)) {
            log.warn("Webhook refused: the signature is invalid or the timestamp is outside the tolerance");
            return ServerResponse.status(HttpStatus.UNAUTHORIZED).build();
        }
        WebhookEvent event = new WebhookEvent(id, request.servletRequest().getContentType(), body);
        try {
            if (!inbox.process(event)) {
                log.debug("{} was already processed", event);
            }
            return ServerResponse.ok().build();
        }
        catch (RuntimeException failure) {
            log.error("{} failed and will be delivered again", event, failure);
            return ServerResponse.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        }
    }
}
