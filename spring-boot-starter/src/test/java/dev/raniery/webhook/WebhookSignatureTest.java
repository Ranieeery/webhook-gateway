package dev.raniery.webhook;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import org.junit.jupiter.api.Test;

class WebhookSignatureTest {

    // Vector published by the Standard Webhooks reference libraries.
    static final String SECRET = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
    static final String ID = "msg_p5jXN8AQM9LWM0D4loKWxJek";
    static final String TIMESTAMP = "1614265330";
    static final String SIGNATURE = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=";
    static final byte[] BODY = "{\"test\": 2432232314}".getBytes(StandardCharsets.UTF_8);
    static final String OTHER_SECRET = "whsec_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    static WebhookSignature at(long epochSecond, String... secrets) {
        return new WebhookSignature(List.of(secrets), Duration.ofMinutes(5),
                Clock.fixed(Instant.ofEpochSecond(epochSecond), ZoneOffset.UTC));
    }

    final WebhookSignature signature = at(1614265330, SECRET);

    @Test
    void acceptsTheReferenceVector() {
        assertThat(signature.isValid(ID, TIMESTAMP, SIGNATURE, BODY)).isTrue();
    }

    @Test
    void acceptsRotatedSecretsAndSeveralSignatures() {
        assertThat(at(1614265330, OTHER_SECRET, SECRET).isValid(ID, TIMESTAMP, "v1,AAAA v2a,x " + SIGNATURE, BODY)).isTrue();
        assertThat(at(1614265330, OTHER_SECRET).isValid(ID, TIMESTAMP, SIGNATURE, BODY)).isFalse();
    }

    @Test
    void refusesAnythingChanged() {
        assertThat(signature.isValid("msg_other", TIMESTAMP, SIGNATURE, BODY)).isFalse();
        assertThat(signature.isValid(ID, "1614265331", SIGNATURE, BODY)).isFalse();
        assertThat(signature.isValid(ID, TIMESTAMP, SIGNATURE, new byte[0])).isFalse();
        assertThat(signature.isValid(ID, TIMESTAMP, SIGNATURE.replace("v1,", "v2,"), BODY)).isFalse();
    }

    @Test
    void refusesOldFutureAndMalformedInput() {
        assertThat(at(1614265330 + 301, SECRET).isValid(ID, TIMESTAMP, SIGNATURE, BODY)).isFalse();
        assertThat(at(1614265330 - 301, SECRET).isValid(ID, TIMESTAMP, SIGNATURE, BODY)).isFalse();
        assertThat(signature.isValid(null, TIMESTAMP, SIGNATURE, BODY)).isFalse();
        assertThat(signature.isValid(ID, null, SIGNATURE, BODY)).isFalse();
        assertThat(signature.isValid(ID, TIMESTAMP, null, BODY)).isFalse();
        assertThat(signature.isValid(ID, "soon", SIGNATURE, BODY)).isFalse();
        assertThat(signature.isValid(ID, "" + Long.MAX_VALUE, SIGNATURE, BODY)).isFalse();
    }

    @Test
    void explainsBadSecretsWithoutRevealingThem() {
        for (String bad : List.of("my-secret", "whsec_short", "whsec_***")) {
            assertThatIllegalArgumentException().isThrownBy(() -> at(0, bad))
                    .withMessageContaining("webhook.secrets").withMessageNotContaining(bad);
        }
        assertThatIllegalArgumentException().isThrownBy(() -> at(0)).withMessageContaining("webhook.secrets");
    }
}
