-- Copy into a migration of your application (Flyway, Liquibase).
CREATE TABLE webhook_inbox (
    id          VARCHAR(255) PRIMARY KEY,
    received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
);
