# Webhook Gateway Spring Boot starter

Receives the events delivered by the [gateway](../README.md): checks the signature and runs
your code **once per event**, even when the event is delivered several times.

Requires Java 17, Spring Boot 4 with Spring MVC, and a relational database. It is not on Maven
Central yet, so install it locally with `mvn install -DskipTests`.

```xml
<dependency>
    <groupId>dev.raniery</groupId>
    <artifactId>webhook-gateway-spring-boot-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

1. Copy [`schema.sql`](src/main/resources/dev/raniery/webhook/schema.sql) into a migration.
2. Configure the secret returned when the destination was created in the gateway:

   ```properties
   webhook.secrets=${WEBHOOK_SECRET}
   ```
3. Declare a handler. The starter exposes `POST /webhooks` by itself:

   ```java
   @Component
   class PaymentHandler implements WebhookHandler {

       @Override
       public void handle(WebhookEvent event) {
           // JPA or JDBC, as usual. If this throws, everything is rolled back
           // and the gateway sends the event again.
       }
   }
   ```

With Spring Security, allow the path and turn CSRF off for it. The signature is what
authenticates the request.

## Why once

The gateway delivers *at least* once, so repeated events are normal. Recording the ID before
processing loses the event if the application crashes in between, and recording it after
processes the event twice. The starter inserts the ID **in the same transaction** as your
changes, so both commit or neither does. When two deliveries arrive together, the unique key
makes the second one wait for the first.

This covers the database only. Calls to other systems can be repeated: give them
`event.id()` as an idempotency key.

A replay from the gateway is also ignored if the event was already processed. To process it
again, delete its row from `webhook_inbox`. Rows are never removed automatically.

## Properties

| Property | Default | |
|---|---|---|
| `webhook.secrets` | required | List. During a rotation, keep the old and the new one |
| `webhook.path` | `/webhooks` | |
| `webhook.tolerance` | `5m` | Accepted difference between the signed time and the clock |
| `webhook.max-body-size` | `10MB` | |

## Tests

```sh
docker build -t webhook-gateway:test ..
GATEWAY_IMAGE=webhook-gateway:test mvn verify
```

They need Docker, and include one that runs the real gateway against an application using JPA.
