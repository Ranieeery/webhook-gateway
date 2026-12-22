package dev.raniery.webhook;

import javax.sql.DataSource;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Runs the handler once per event by recording the event ID in the handler's transaction. */
final class WebhookInbox {

    private final JdbcClient jdbc;
    private final DataSource dataSource;
    private final TransactionTemplate transaction;
    private final WebhookHandler handler;

    WebhookInbox(DataSource dataSource, PlatformTransactionManager transactionManager, WebhookHandler handler) {
        this.jdbc = JdbcClient.create(dataSource);
        this.dataSource = dataSource;
        this.transaction = new TransactionTemplate(transactionManager);
        this.handler = handler;
    }

    /**
     * Returns false when the event had already been processed. If the same event arrives twice
     * at once, the unique key makes the second wait for the first one to commit or roll back.
     */
    boolean process(WebhookEvent event) {
        try {
            transaction.executeWithoutResult(status -> {
                // The ID and the handler's changes must commit together, or the guarantee is void.
                if (!TransactionSynchronizationManager.hasResource(dataSource)) {
                    throw new IllegalStateException(
                            "The primary transaction manager does not manage the primary DataSource");
                }
                record(event.id());
                handler.handle(event);
            });
            return true;
        }
        catch (AlreadyProcessedException repeated) {
            return false;
        }
    }

    private void record(String id) {
        try {
            jdbc.sql("INSERT INTO webhook_inbox (id) VALUES (?)").param(id).update();
        }
        catch (DuplicateKeyException repeated) {
            // Its own type, so that a duplicate key raised by the handler stays an error.
            throw new AlreadyProcessedException();
        }
    }

    private static final class AlreadyProcessedException extends RuntimeException {

        AlreadyProcessedException() {
            super(null, null, false, false);
        }
    }
}
