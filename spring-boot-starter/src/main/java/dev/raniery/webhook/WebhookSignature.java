package dev.raniery.webhook;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Symmetric signatures of the Standard Webhooks 1.0.0 specification. */
final class WebhookSignature {

    private static final String SECRET_PREFIX = "whsec_";
    private static final String VERSION_PREFIX = "v1,";

    private final List<SecretKeySpec> keys;
    private final Duration tolerance;
    private final Clock clock;

    WebhookSignature(List<String> secrets, Duration tolerance, Clock clock) {
        if (secrets.isEmpty()) {
            throw new IllegalArgumentException(
                    "Set webhook.secrets with the secret returned when the destination was created in the gateway");
        }
        this.keys = secrets.stream().map(WebhookSignature::parse).toList();
        this.tolerance = tolerance;
        this.clock = clock;
    }

    /** True when any signature in the header matches any of the secrets. */
    boolean isValid(String id, String timestamp, String signatures, byte[] body) {
        if (id == null || id.isEmpty() || timestamp == null || signatures == null || !isRecent(timestamp)) {
            return false;
        }
        for (SecretKeySpec key : keys) {
            byte[] expected = sign(key, id, timestamp, body).getBytes(StandardCharsets.UTF_8);
            for (String candidate : signatures.split(" ")) {
                if (MessageDigest.isEqual(expected, candidate.getBytes(StandardCharsets.UTF_8))) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean isRecent(String timestamp) {
        try {
            Instant signedAt = Instant.ofEpochSecond(Long.parseLong(timestamp));
            return Duration.between(signedAt, clock.instant()).abs().compareTo(tolerance) <= 0;
        }
        catch (RuntimeException invalid) { // not a number, or outside the range of Instant
            return false;
        }
    }

    static String sign(SecretKeySpec key, String id, String timestamp, byte[] body) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(key);
            mac.update((id + "." + timestamp + ".").getBytes(StandardCharsets.UTF_8));
            return VERSION_PREFIX + Base64.getEncoder().encodeToString(mac.doFinal(body));
        }
        catch (GeneralSecurityException impossible) { // every JVM provides HmacSHA256
            throw new IllegalStateException(impossible);
        }
    }

    static SecretKeySpec parse(String secret) {
        try {
            if (secret.startsWith(SECRET_PREFIX)) {
                byte[] key = Base64.getDecoder().decode(secret.substring(SECRET_PREFIX.length()));
                if (key.length >= 24 && key.length <= 64) {
                    return new SecretKeySpec(key, "HmacSHA256");
                }
            }
        }
        catch (IllegalArgumentException notBase64) {
            // reported below, without the value
        }
        throw new IllegalArgumentException("webhook.secrets must hold whsec_ followed by 24 to 64 bytes in base64");
    }
}
