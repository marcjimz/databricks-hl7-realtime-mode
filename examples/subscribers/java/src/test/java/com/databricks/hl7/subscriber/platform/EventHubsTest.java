package com.databricks.hl7.subscriber.platform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.security.auth.callback.Callback;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class EventHubsTest {

    /** A clock the test moves by hand. */
    static final class MutableClock extends Clock {
        Instant now = Instant.parse("2026-11-03T12:00:00Z");

        @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
    }

    @AfterEach
    void reset() {
        EventHubs.Handler.tokens = null;
    }

    @Test
    void cachesTheTokenUntilCloseToExpiry() {
        var clock = new MutableClock();
        var calls = new AtomicInteger();
        var tokens = new EventHubs.Tokens(
                () -> new EventHubs.Token("t" + calls.incrementAndGet(), clock.now.plus(Duration.ofHours(1))), clock);

        assertEquals("t1", tokens.get().value());
        clock.now = clock.now.plus(Duration.ofMinutes(50));
        assertEquals("t1", tokens.get().value(), "still more than the refresh margin away from expiry");
        clock.now = clock.now.plus(Duration.ofMinutes(6));
        assertEquals("t2", tokens.get().value(), "within the refresh margin: mint a new token");
        assertEquals(2, calls.get());
    }

    @Test
    void rejectsAnEmptyToken() {
        var clock = new MutableClock();
        var tokens = new EventHubs.Tokens(() -> new EventHubs.Token(" ", clock.now.plusSeconds(3600)), clock);
        assertThrows(IllegalStateException.class, tokens::get);
    }

    @Test
    void answersKafkaWithTheCurrentToken() throws Exception {
        Instant expiry = Instant.parse("2026-11-03T13:00:00Z");
        Clock clock = Clock.fixed(Instant.parse("2026-11-03T12:00:00Z"), ZoneOffset.UTC);
        EventHubs.Handler.tokens = new EventHubs.Tokens(() -> new EventHubs.Token("aad-token", expiry), clock);

        var callback = login();
        assertNotNull(callback.token());
        assertEquals("aad-token", callback.token().value());
        assertEquals(expiry.toEpochMilli(), callback.token().lifetimeMs());
    }

    /** What Kafka's OAUTHBEARER login gets from the handler. */
    private static OAuthBearerTokenCallback login() throws Exception {
        var handler = new EventHubs.Handler();
        handler.configure(Map.of(), "OAUTHBEARER", List.of());
        var callback = new OAuthBearerTokenCallback();
        handler.handle(new Callback[] {callback});
        return callback;
    }

    @Test
    void kafkaGetsTheAppsOwnTokensOnceRegisteredAndTheFirstCanBeFetchedBeforeAnyClient() throws Exception {
        Instant expiry = Instant.now().plus(Duration.ofHours(1)).truncatedTo(ChronoUnit.SECONDS);
        var calls = new AtomicInteger();
        var tokens = EventHubs.use(() -> {
            calls.incrementAndGet();
            return new EventHubs.Token("aad-token", expiry);
        });  // as useCredential registers the mint from the app's own credential

        assertEquals("aad-token", tokens.get().value(), "in hand before any Kafka client exists");
        var callback = login();
        assertEquals("aad-token", callback.token().value());
        assertEquals(expiry.toEpochMilli(), callback.token().lifetimeMs());
        assertEquals(1, calls.get(), "the same source: cached, not minted again");
        assertSame(tokens, EventHubs.Handler.tokens);
    }

    @Test
    void aMintUnityCatalogRefusesReachesKafkaAsIs() {
        EventHubs.use(() -> {
            throw new IllegalStateException("PERMISSION_DENIED: User does not have ACCESS on Credential");
        });
        var e = assertThrows(IllegalStateException.class, EventHubsTest::login,
                "no ACCESS on the credential: Kafka's login fails with Unity Catalog's reason");
        assertTrue(e.getMessage().contains("ACCESS"));
    }

    @Test
    void consumerUsesEntraOAuthBearerAndNoSecrets() {
        var p = EventHubs.consumer("ns1.servicebus.windows.net:9093", "app-a");  // as getConnection returns it

        assertEquals("ns1.servicebus.windows.net:9093", p.get("bootstrap.servers"));
        assertEquals("SASL_SSL", p.get("security.protocol"));
        assertEquals("OAUTHBEARER", p.get("sasl.mechanism"));
        assertEquals(EventHubs.Handler.class.getName(), p.get("sasl.login.callback.handler.class"));
        assertEquals("app-a", p.get("group.id"));
        String jaas = (String) p.get("sasl.jaas.config");
        assertTrue(jaas.startsWith("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required"));
        assertFalse(jaas.contains("password"), "no connection strings or keys");
    }

    @Test
    void theProducerAuthenticatesLikeTheConsumerAndIsNotAConsumer() {
        var p = EventHubs.producer("ns1.servicebus.windows.net:9093");  // the E2E's forged write
        var c = EventHubs.consumer("ns1.servicebus.windows.net:9093", "app-a");
        for (String k : List.of("bootstrap.servers", "security.protocol", "sasl.mechanism", "sasl.jaas.config",
                "sasl.login.callback.handler.class", "metadata.max.age.ms", "connections.max.idle.ms")) {
            assertEquals(c.get(k), p.get(k), k);
        }
        for (String k : List.of("group.id", "enable.auto.commit", "auto.offset.reset", "key.deserializer",
                "value.deserializer", "session.timeout.ms")) {
            assertFalse(p.containsKey(k), k);
        }
        assertEquals("org.apache.kafka.common.serialization.StringSerializer", p.get("value.serializer"));
        assertEquals("20000", p.get("request.timeout.ms"), "as the Python example's producer_config");
        assertEquals("30000", p.get("delivery.timeout.ms"));
    }

    @Test
    void followsMicrosoftsEventHubsClientGuidanceAndCommitsOnlyAfterHandling() {
        var p = EventHubs.consumer("ns1.servicebus.windows.net:9093", "app-a");
        assertTrue(Integer.parseInt((String) p.get("metadata.max.age.ms")) < 240_000, "Azure closes idle links at 240 s");
        assertTrue(Integer.parseInt((String) p.get("connections.max.idle.ms")) < 240_000);
        assertEquals("false", p.get("enable.auto.commit"));
    }
}
