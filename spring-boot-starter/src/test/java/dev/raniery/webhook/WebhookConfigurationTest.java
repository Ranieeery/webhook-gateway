package dev.raniery.webhook;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.Mockito.mock;

import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.transaction.PlatformTransactionManager;

class WebhookConfigurationTest {

    final WebApplicationContextRunner application = new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(WebhookAutoConfiguration.class))
            .withBean(DataSource.class, () -> mock(DataSource.class))
            .withBean(PlatformTransactionManager.class, () -> mock(PlatformTransactionManager.class));

    @Test
    void staysOutOfTheWayWithoutAHandler() {
        application.run(context -> assertThat(context).hasNotFailed().doesNotHaveBean("webhookRoute"));
    }

    @Test
    void doesNotStartWithoutASecret() {
        application.withBean(WebhookHandler.class, () -> event -> { })
                .run(context -> assertThat(context.getStartupFailure()).rootCause()
                        .hasMessageContaining("Set webhook.secrets"));
    }

    @Test
    void refusesToRunWhenTheTransactionDoesNotCoverTheDataSource() {
        var inbox = new WebhookInbox(mock(DataSource.class), mock(PlatformTransactionManager.class),
                event -> { throw new AssertionError("must not be called"); });
        assertThatIllegalStateException()
                .isThrownBy(() -> inbox.process(new WebhookEvent("evt_1", null, new byte[0])))
                .withMessageContaining("does not manage");
    }
}
