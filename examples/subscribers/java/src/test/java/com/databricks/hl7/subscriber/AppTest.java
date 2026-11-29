package com.databricks.hl7.subscriber;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.databricks.hl7.subscriber.api.Api;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AppTest {

    @Test
    void findsTheSettingsFromTheRepoRootThroughTheAppsOwnDirectory(@TempDir Path tmp) throws IOException {
        var root = Files.createDirectories(tmp.resolve("repo"));
        var apps = Files.createDirectories(root.resolve("examples/subscribers/apps")); // shared with the Python example
        var file = Files.writeString(apps.resolve("sp-app-a.properties"), "");
        var home = Files.createDirectories(root.resolve("examples/subscribers/java"));
        var dirs = List.of(root, home, home.getParent());

        assertEquals(file, App.settingsFile(null, dirs), "run from the repo root");
        assertEquals(file, App.settingsFile(null, List.of(home, home, home.getParent())), "run from examples/subscribers/java");
        var own = Files.writeString(root.resolve("subscriber.properties"), "");
        assertEquals(own, App.settingsFile(null, dirs), "the current directory wins");
        assertNull(App.settingsFile(null, List.of(tmp)), "none: all settings as arguments");

        Files.writeString(apps.resolve("sp-app-b.properties"), "");
        assertThrows(IllegalArgumentException.class, () -> App.settingsFile(null, List.of(home.getParent())),
                "several apps: name one");
    }

    @Test
    void argumentsOverrideTheFileAndSecretsAreRefused(@TempDir Path tmp) throws IOException {
        var f = Files.writeString(tmp.resolve("x.properties"), "api.url = https://a\nconsumer.group = g1\n");
        var p = App.settings(List.of(f.toString(), "consumer.group=g2", "--duration=PT1M"));
        assertEquals("https://a", p.getProperty("api.url"));
        assertEquals("g2", p.getProperty("consumer.group"));
        assertNull(p.getProperty("--duration"));

        assertThrows(IllegalArgumentException.class, () -> App.settings(List.of(f.toString(), "client_secret=x")));
        assertThrows(IllegalArgumentException.class, () -> App.required(p, "api.app"), "a setting the app needs");
    }

    @Test
    void durationsReadLikeThePythonExamples() {
        assertEquals(java.time.Duration.ofSeconds(40), App.duration(List.of("--duration=40")));
        assertEquals(java.time.Duration.ofSeconds(90), App.duration(List.of("--duration=PT1M30S")));
        assertNull(App.duration(List.of("--e2e")));
        assertThrows(IllegalArgumentException.class, () -> App.duration(List.of("--duration=soon")));
    }

    @Test
    void theApiIsFoundByAppNameUnlessItsUrlIsSet() {
        var p = new java.util.Properties();
        p.setProperty("api.url", " https://api ");
        assertEquals("https://api", App.apiUrl(null, p), "api.url wins: no lookup");
        assertThrows(IllegalArgumentException.class, () -> App.apiUrl(null, new java.util.Properties()), "needs api.app");
    }

    @Test
    void onlyAServicePrincipalMayRunTheApp() {
        assertTrue(App.isServicePrincipal("00000000-0000-4000-8000-000000000001"));
        assertFalse(App.isServicePrincipal("someone@example.com"));
        assertFalse(App.isServicePrincipal(null));
    }

    // --- Who runs it: a service principal by default, a person only with identity=user (the Python example's sign_in)
    private static final String SP = "00000000-0000-4000-8000-000000000001";

    @Test
    void aPersonIsRefusedUnlessIdentityIsUser() {
        assertEquals("signed in as someone@example.com, not a service principal: check profile me "
                + "(to run as yourself, set identity=user)", App.identityProblem("service_principal", "someone@example.com", "me"));
        assertNull(App.identityProblem("user", "someone@example.com", ""), "identity=user: a person may");
        assertEquals("signed in as " + SP + ", a service principal, but identity=user (drop identity=user)",
                App.identityProblem("user", SP, ""), "explicit both ways");
        assertNull(App.identityProblem("service_principal", SP, ""));
    }

    @Test
    void identityIsAServicePrincipalUnlessSetToUser() {
        var p = new java.util.Properties();
        assertEquals("service_principal", App.identity(p), "the default");
        p.setProperty("identity", " user ");
        assertEquals("user", App.identity(p));
        p.setProperty("identity", "person");
        assertThrows(IllegalArgumentException.class, () -> App.identity(p));
    }

    @Test
    void aServicePrincipalsProfileIsOAuthM2mOnlyAndAUsersSignsInItsOwnWay() {
        var p = new java.util.Properties();
        p.setProperty("databricks.profile", "me");
        assertEquals("oauth-m2m", App.signInConfig(p).getAuthType());
        p.setProperty("identity", "user");
        assertEquals("me", App.signInConfig(p).getProfile());
        assertNull(App.signInConfig(p).getAuthType(), "a user's profile signs in its own way (databricks-cli, U2M)");
        var ambient = App.signInConfig(new java.util.Properties());
        assertNull(ambient.getProfile(), "no profile: the ambient identity");
        assertNull(ambient.getAuthType());
    }

    @Test
    void theApiIsHttpsOnly() {
        assertThrows(IllegalArgumentException.class, () -> Api.connect("http://example.com", () -> "t"));
    }

    // --- The destination: both settings or neither (the Python example's destination()) -----------------------------
    @Test
    void theDestinationIsBothSettingsOrNeither() {
        var p = new java.util.Properties();
        assertNull(App.destination(p), "none: the API keeps the one declared before");
        p.setProperty("destination.topic", " cat.subscribers.my-app ");
        assertThrows(IllegalArgumentException.class, () -> App.destination(p), "one without the other is a mistake");
        p.setProperty("destination.credential", "sub_my_app_eventhubs");
        var d = App.destination(p);
        assertEquals("cat.subscribers.my-app", d.getTopic());
        assertEquals("sub_my_app_eventhubs", d.getCredential());
        assertEquals(List.of("destination.topic", "destination.credential"), App.DESTINATION_SETTINGS);
    }

    @Test
    void theDeclareBodyCarriesTheDestinationOnlyWhenGiven() {
        var rules = new java.util.LinkedHashMap<String, String>();
        rules.put("k", "SELECT patient_id FROM silver_observations WHERE value_num > 6");
        assertNull(Api.declared(rules).getDestination());
        assertNull(Api.declared(rules, null).getDestination(), "registered: the API has it");
        var d = Api.declared(rules, new com.databricks.hl7.subscriber.api.model.Destination().topic("t").credential("c"));
        assertEquals("t", d.getDestination().getTopic());
        assertEquals(1, d.getSubscriptions().size());
    }
}
