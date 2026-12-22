package dev.raniery.webhook;

import java.time.Clock;

import javax.sql.DataSource;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.RouterFunctions;
import org.springframework.web.servlet.function.ServerResponse;

/** Exposes the endpoint when the application declares a {@link WebhookHandler}. */
@AutoConfiguration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnBean(WebhookHandler.class)
@EnableConfigurationProperties(WebhookProperties.class)
public class WebhookAutoConfiguration {

    @Bean
    RouterFunction<ServerResponse> webhookRoute(WebhookProperties properties, DataSource dataSource,
            PlatformTransactionManager transactionManager, WebhookHandler handler) {
        WebhookEndpoint endpoint = new WebhookEndpoint(
                new WebhookSignature(properties.secrets(), properties.tolerance(), Clock.systemUTC()),
                new WebhookInbox(dataSource, transactionManager, handler),
                Math.toIntExact(properties.maxBodySize().toBytes()));
        return RouterFunctions.route().POST(properties.path(), endpoint::receive).build();
    }
}
