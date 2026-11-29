package com.databricks.hl7.subscriber.platform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.databricks.hl7.subscriber.api.SubscriptionsApi;
import com.databricks.hl7.subscriber.api.client.ApiClient;
import com.databricks.hl7.subscriber.api.client.ApiException;
import com.databricks.hl7.subscriber.api.model.TopicToken;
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
        assertEquals("t2", tokens.get().value(), "within the refresh margin: fetch a new token");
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

    private interface Answer {
        TopicToken get() throws ApiException;
    }

    /** The generated client, answering getTopicToken as the Subscription API would. */
    private static SubscriptionsApi api(Answer answer) {
        return new SubscriptionsApi(new ApiClient()) {
            @Override
            public TopicToken getTopicToken() throws ApiException {
                return answer.get();
            }
        };
    }

    @Test
    void takesTheTopicTokenFromTheApi() {
        var t = EventHubs.fromApi(api(() -> new TopicToken().token("aad-token")
                .expiresAt("2026-11-03T13:00:00.250000+00:00")));  // as the API writes it
        assertEquals(new EventHubs.Token("aad-token", Instant.parse("2026-11-03T13:00:00.250Z")), t);
    }

    @Test
    void asksTheApiAgainBeforeTheTokenExpires() {
        var clock = new MutableClock();
        var calls = new AtomicInteger();
        var api = api(() -> new TopicToken().token("t" + calls.incrementAndGet())
                .expiresAt(clock.now.plus(Duration.ofHours(1)).toString()));
        var tokens = new EventHubs.Tokens(() -> EventHubs.fromApi(api), clock);

        assertEquals("t1", tokens.get().value());
        clock.now = clock.now.plus(Duration.ofMinutes(54));
        assertEquals("t1", tokens.get().value(), "more than the refresh margin before expiresAt: kept");
        clock.now = clock.now.plus(Duration.ofMinutes(2));
        assertEquals("t2", tokens.get().value(), "inside the margin: asked for again, before it expires");
        assertEquals(2, calls.get());
    }

    @Test
    void kafkaGetsTheApisTokenOnceUseApiIsCalled() throws Exception {
        Instant expiry = Instant.now().plus(Duration.ofHours(1)).truncatedTo(ChronoUnit.SECONDS);
        var tokens = EventHubs.useApi(api(() -> new TopicToken().token("aad-token").expiresAt(expiry.toString())));

        var callback = login();
        assertEquals("aad-token", callback.token().value());
        assertEquals(expiry.toEpochMilli(), callback.token().lifetimeMs());
        assertEquals("aad-token", tokens.get().value(), "the same source: cached, not asked for again");
    }

    @Test
    void aTokenTheApiCantIssueReachesKafkaWithItsCodeAndTheGrantItNeeds() throws Exception {
        String body = "{\"code\": \"TOKEN_UNAVAILABLE\", \"message\": \"the Subscription API can't issue app-a's token: "
                + "PERMISSION_DENIED. The platform grants it: GRANT ACCESS ON SERVICE CREDENTIAL `sub_app_a_eventhubs` "
                + "TO `<the Subscription API App's service principal>`\"}";
        var api = api(() -> {
            throw new ApiException(503, "getTopicToken call failed with: 503", null, body);
        });

        var refused = assertThrows(EventHubs.Refused.class, () -> EventHubs.fromApi(api));
        assertEquals(503, refused.status());
        assertEquals("TOKEN_UNAVAILABLE", refused.code());
        assertTrue(refused.getMessage().startsWith("TOKEN_UNAVAILABLE: the Subscription API can't issue app-a's token"));
        assertTrue(refused.getMessage().contains("GRANT ACCESS ON SERVICE CREDENTIAL `sub_app_a_eventhubs`"));

        EventHubs.useApi(api);
        var callback = login();
        assertNull(callback.token(), "no token");
        assertEquals("TOKEN_UNAVAILABLE", callback.errorCode());
        assertEquals(refused.getMessage(), callback.errorDescription(), "Kafka's login fails with the API's reason");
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
