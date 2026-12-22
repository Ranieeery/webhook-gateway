package dev.raniery.webhook;

import java.time.Duration;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

/**
 * @param path        where the gateway delivers the events
 * @param secrets     destination secrets, starting with whsec_. More than one is accepted, so
 *                    that a secret can be replaced without downtime
 * @param tolerance   largest accepted difference between the signed timestamp and the clock
 * @param maxBodySize larger requests are refused
 */
@ConfigurationProperties("webhook")
public record WebhookProperties(
        @DefaultValue("/webhooks") String path,
        @DefaultValue List<String> secrets,
        @DefaultValue("5m") Duration tolerance,
        @DefaultValue("10MB") DataSize maxBodySize) {

    @Override
    public String toString() {
        return "WebhookProperties[path=" + path + ", secrets=" + secrets.size() + "]";
    }
}
