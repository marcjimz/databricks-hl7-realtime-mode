package com.databricks.hl7.subscriber.platform;

import com.databricks.hl7.subscriber.api.Api;
import com.databricks.hl7.subscriber.api.SubscriptionsApi;
import com.databricks.hl7.subscriber.api.client.ApiException;
import com.databricks.hl7.subscriber.api.model.Refusal;
import com.databricks.hl7.subscriber.api.model.TopicToken;
import com.databricks.sdk.WorkspaceClient;
import com.databricks.sdk.service.catalog.GenerateTemporaryServiceCredentialAzureOptions;
import com.databricks.sdk.service.catalog.GenerateTemporaryServiceCredentialRequest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.function.Supplier;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.AppConfigurationEntry;
import org.apache.kafka.common.security.auth.AuthenticateCallbackHandler;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback;

/**
 * Reading this app's own Event Hub with no Azure secret and no permission on any credential. The Subscription API
 * issues a short-lived Entra token for the app's topic (getTopicToken: from the app's service credential
 * sub_&lt;app&gt;_eventhubs, whose identity has Data Receiver on this app's hub only), Kafka gets it through the
 * OAUTHBEARER callback, and the consumer follows Microsoft's Event Hubs client guidance.
 */
public final class EventHubs {
    private EventHubs() { }

    static final Duration REFRESH_MARGIN = Duration.ofMinutes(5);

    public record Token(String value, Instant expiresAt) { }

    /** A token source, cached until close to expiry. */
    public static final class Tokens implements Supplier<Token> {
        private final Supplier<Token> fetch;
        private final Clock clock;
        private Token current;

        public Tokens(Supplier<Token> fetch, Clock clock) {
            this.fetch = Objects.requireNonNull(fetch);
            this.clock = Objects.requireNonNull(clock);
        }

        @Override
        public synchronized Token get() {
            if (current == null || clock.instant().isAfter(current.expiresAt().minus(REFRESH_MARGIN))) {
                Token t = fetch.get();
                if (t == null || t.value() == null || t.value().isBlank()) {
                    throw new IllegalStateException("the Subscription API returned no Event Hubs token");
                }
                current = t;
            }
            return current;
        }
    }

    /** The Subscription API didn't issue a token: its HTTP status and the contract's {code, message}. */
    public static final class Refused extends IllegalStateException {
        private final int status;
        private final String code;

        Refused(int status, Refusal problem) {
            super(problem.getCode() + ": " + problem.getMessage());
            this.status = status;
            this.code = problem.getCode();
        }

        public int status() { return status; }
        public String code() { return code; }
    }

    /**
     * One token for this app's topic from the Subscription API, which issues it from the app's credential. A refusal is
     * {@link Refused}, e.g. 503 TOKEN_UNAVAILABLE, whose message names the GRANT the platform hasn't made.
     */
    public static Token fromApi(SubscriptionsApi api) {
        try {
            TopicToken t = api.getTopicToken();
            return new Token(t.getToken(), OffsetDateTime.parse(t.getExpiresAt()).toInstant());
        } catch (ApiException e) {
            throw new Refused(e.getCode(), Api.problem(e));
        }
    }

    /**
     * Use the API's tokens in every Kafka client this process creates: asked for again REFRESH_MARGIN before they
     * expire. Returns them, so the first can be fetched before any Kafka client exists.
     */
    public static Tokens useApi(SubscriptionsApi api) {
        var tokens = new Tokens(() -> fromApi(api), Clock.systemUTC());
        Handler.tokens = tokens;
        return tokens;
    }

    /**
     * One token straight from Unity Catalog: PERMISSION_DENIED unless this identity has ACCESS on `credential`. An app
     * has none (the API issues its token), so only the E2E calls this, to show that.
     */
    public static Token mint(WorkspaceClient workspace, String credential, String scope) {
        var c = workspace.credentials().generateTemporaryServiceCredential(new GenerateTemporaryServiceCredentialRequest()
                .setCredentialName(credential)
                .setAzureOptions(new GenerateTemporaryServiceCredentialAzureOptions().setResources(List.of(scope))));
        return new Token(c.getAzureAad().getAadToken(), Instant.ofEpochMilli(c.getExpirationTime()));
    }

    /** Kafka consumer settings: Entra OAUTHBEARER (no keys) plus Microsoft's Event Hubs client guidance. */
    public static Properties consumer(String bootstrapServers, String groupId) {
        var p = auth(bootstrapServers);
        p.put("group.id", groupId);
        p.put("enable.auto.commit", "false");
        p.put("auto.offset.reset", "latest");
        p.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("request.timeout.ms", "60000");
        p.put("session.timeout.ms", "30000");
        return p;
    }

    /** Kafka producer settings (the E2E checks use one to prove the app can't write to its own hub). */
    public static Properties producer(String bootstrapServers) {
        var p = auth(bootstrapServers);
        p.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("request.timeout.ms", "20000");
        p.put("delivery.timeout.ms", "30000");
        p.put("max.block.ms", "30000");
        return p;
    }

    private static Properties auth(String bootstrapServers) {
        var p = new Properties();
        p.put("bootstrap.servers", bootstrapServers);
        p.put("security.protocol", "SASL_SSL");
        p.put("sasl.mechanism", "OAUTHBEARER");
        p.put("sasl.jaas.config", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;");
        p.put("sasl.login.callback.handler.class", Handler.class.getName());
        // learn.microsoft.com/azure/event-hubs/apache-kafka-configurations: Azure closes idle connections after 240 s.
        p.put("metadata.max.age.ms", "180000");
        p.put("connections.max.idle.ms", "180000");
        return p;
    }

    /** Kafka's SASL/OAUTHBEARER login callback; Kafka creates it by class name, so it reads the registered tokens. */
    public static final class Handler implements AuthenticateCallbackHandler {
        static volatile Tokens tokens;

        @Override
        public void configure(Map<String, ?> configs, String saslMechanism, List<AppConfigurationEntry> entries) {
            if (!"OAUTHBEARER".equals(saslMechanism)) throw new IllegalArgumentException("Unexpected: " + saslMechanism);
        }

        @Override
        public void handle(Callback[] callbacks) throws UnsupportedCallbackException {
            for (Callback callback : callbacks) {
                if (!(callback instanceof OAuthBearerTokenCallback c)) throw new UnsupportedCallbackException(callback);
                Tokens source = tokens;
                if (source == null) throw new IllegalStateException("No Event Hubs token source registered");
                Token t;
                try {
                    t = source.get();
                } catch (Refused e) {
                    c.error(e.code(), e.getMessage(), null);  // Kafka's login then fails with the API's reason
                    continue;
                }
                c.token(new Bearer(t.value(), t.expiresAt().toEpochMilli()));
            }
        }

        @Override
        public void close() { }
    }

    private record Bearer(String value, long lifetimeMs) implements OAuthBearerToken {
        @Override public Set<String> scope() { return Set.of(); }
        @Override public String principalName() { return "unity-catalog-service-credential"; }
        @Override public Long startTimeMs() { return null; }
    }
}
