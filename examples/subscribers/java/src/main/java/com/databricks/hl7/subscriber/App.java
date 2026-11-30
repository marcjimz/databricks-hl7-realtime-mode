package com.databricks.hl7.subscriber;

import com.databricks.hl7.subscriber.api.Api;
import com.databricks.hl7.subscriber.api.SubscriptionsApi;
import com.databricks.hl7.subscriber.api.client.ApiException;
import com.databricks.hl7.subscriber.api.model.Accepted;
import com.databricks.hl7.subscriber.api.model.Cancelled;
import com.databricks.hl7.subscriber.api.model.Connection;
import com.databricks.hl7.subscriber.api.model.DeclareResult;
import com.databricks.hl7.subscriber.api.model.Destination;
import com.databricks.hl7.subscriber.api.model.Refusal;
import com.databricks.hl7.subscriber.api.model.Status;
import com.databricks.hl7.subscriber.api.model.Status.StateEnum;
import com.databricks.hl7.subscriber.api.model.Subscription;
import com.databricks.hl7.subscriber.e2e.E2E;
import com.databricks.hl7.subscriber.notifications.Listener;
import com.databricks.hl7.subscriber.platform.EventHubs;
import com.databricks.sdk.WorkspaceClient;
import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.service.iam.MeRequest;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;

/**
 * An example subscriber app. Signs in as its own Databricks service principal, declares {@link MySubscriptions} to the
 * Subscription API (through the client generated from its contract, docs/api/openapi.json), waits until the hub runs
 * exactly those revisions, then prints the notifications that arrive on its own Event Hub. The API does the rest:
 * Databricks compiles each rule as this app, the registry keeps it, the hub runs it.
 *
 * <p>Nothing is silent. Exit 2: a rule was refused (Databricks' error, or a shape the hub won't run), or the destination
 * was (DESTINATION_REQUIRED, DESTINATION_TAKEN, DESTINATION_IMMUTABLE). 3: the hub can't run one. 4: the hub didn't
 * confirm in time or isn't processing. 5: not signed in as the identity the settings name (a service principal unless
 * identity=user). 6: this identity isn't set up as a subscriber: it can't see the Subscription API's App (CAN USE), the
 * platform hasn't configured the API (NOT_CONFIGURED), or it holds no ACCESS on its own service credential.
 *
 * <pre>
 *   java -jar hl7-subscriber.jar [file.properties] [key=value ...] [--duration=300|PT5M] [--e2e]
 * </pre>
 *
 * Settings: databricks.profile (the service principal), api.app (the Subscription API's Databricks App name; its URL is
 * looked up, so a rebuilt workspace needs no change; api.url overrides it), and the app's destination,
 * destination.topic (its own Event Hub) and destination.credential (the Unity Catalog service credential it reads it
 * with), needed on its first declare and kept by the API from then on (an app already registered may leave them out).
 * Self-service: nothing is configured per app by the platform; what the app may read is its own Unity Catalog grants
 * (membership of the subscribers group). The Kafka bootstrap servers and token scope come from the API
 * (getConnection). The settings are read from the file (default subscriber.properties, else the one file in apps/,
 * which `make registry` writes to examples/subscribers/apps on dev; looked up in the current directory, then the app's
 * home and its parent) plus key=value arguments. --e2e runs the end-to-end checks instead.
 *
 * <p>A person runs it as themselves only explicitly, with identity=user (their own CLI profile, or none for the ambient
 * identity). Notebooks are the Python example's (notebook.py): a notebook's token needs exchanging for one the API's App
 * accepts, which this app, run as a jar, never does.
 */
public final class App {
    static final int WAIT_SECONDS = 120;
    static final int POLL_SECONDS = 25;
    /** The identity setting; the first is the default. */
    static final List<String> IDENTITIES = List.of("service_principal", "user");
    /** The destination settings: both, or neither (the API keeps the destination once declared). */
    static final List<String> DESTINATION_SETTINGS = List.of("destination.topic", "destination.credential");
    private static final Duration HEALTH_CHECK_EVERY = Duration.ofSeconds(30);

    public static void main(String[] args) throws Exception {
        List<String> argv = List.of(args);
        Properties cfg = settings(argv);
        WorkspaceClient workspace = signIn(cfg);
        SubscriptionsApi api = Api.connect(apiUrl(workspace, cfg), () -> bearer(workspace));
        if (argv.contains("--e2e")) System.exit(E2E.run(workspace, api, cfg));
        Duration runFor = duration(argv);

        // 1. Declare what the code says, with this app's destination (its topic and credential) the first time.
        //    Databricks compiles each rule as this app in this call: ACCEPTED, or refused with its error.
        DeclareResult declared;
        try {
            declared = api.declare(Api.declared(MySubscriptions.all(), destination(cfg)));
        } catch (ApiException e) {
            if (e.getCode() != 422) exit(3, "the Subscription API answered " + e.getCode() + ": " + Api.problem(e).getMessage());
            List<Refusal> refused = Api.refusals(e);
            for (Refusal r : refused) {
                System.out.printf("refused     %-22s %s: %s%n", r.getName() == null ? "" : r.getName(), r.getCode(),
                        firstLine(r.getMessage()));
            }
            if (refused.stream().anyMatch(r -> "DESTINATION_REQUIRED".equals(r.getCode()))) {
                exit(2, "this app has no destination yet: set " + String.join(" and ", DESTINATION_SETTINGS));
            }
            exit(2, refused.size() + " subscription(s) refused; fix MySubscriptions.java");
            return;
        }
        Map<String, Integer> current = new HashMap<>();  // subscriptionId -> revision
        for (Accepted s : declared.getAccepted()) {
            current.put(s.getSubscriptionId(), s.getRevision());
            System.out.printf("subscribed  %-22s revision %d ACCEPTED%s%n            %s%n", s.getName(), s.getRevision(),
                    Boolean.TRUE.equals(s.getUnchanged()) ? " (unchanged)" : "", s.getQuery());
        }
        for (Cancelled s : declared.getCancelled()) {
            System.out.printf("cancelled   %-22s (no longer in MySubscriptions)%n", s.getName());
        }
        if (current.isEmpty()) exit(0, "no subscriptions declared in MySubscriptions.java");

        // 2. Wait until the hub runs exactly these revisions: READY, FAILED, or not within WAIT_SECONDS. The API holds
        //    each call for up to POLL_SECONDS (short, so no proxy in between cuts it off).
        Instant deadline = Instant.now().plusSeconds(WAIT_SECONDS);
        Status status;
        while (true) {
            long left = Math.max(1, Duration.between(Instant.now(), deadline).getSeconds());
            try {
                status = api.getStatus((int) Math.min(POLL_SECONDS, left));
            } catch (ApiException e) {
                exit(4, "the Subscription API answered " + e.getCode() + ": " + Api.problem(e).getMessage());
                return;
            }
            if (status.getState() == StateEnum.READY || status.getState() == StateEnum.FAILED
                    || !Instant.now().isBefore(deadline)) break;
        }
        for (Subscription s : status.getSubscriptions()) {
            if (Boolean.TRUE.equals(s.getEnabled()) && !"PENDING".equals(s.getState())) {
                System.out.printf("hub         %-22s revision %d %s%n", s.getName(), s.getRevision(), s.getState());
            }
        }
        switch (status.getState()) {
            case READY -> { }
            case FAILED -> exit(3, "the hub can't run " + status.getProblems());
            default -> exit(4, status.getState() + ": " + status.getProblems()
                    + " (are the subscription hub pipelines running? make demo dev)");
        }

        // 3. How to read this app's topic: the API knows (its registered destination, the Kafka bootstrap servers, the
        //    token scope), so the app configures nothing else.
        Connection connection = connect(api);

        // 4. Consume the topic with a token Unity Catalog mints from this app's own credential (no Azure secret here).
        topicTokens(workspace, connection);
        String group = cfg.getProperty("consumer.group", cfg.getProperty("databricks.profile", "subscriber"));
        try (var consumer = new KafkaConsumer<String, String>(EventHubs.consumer(connection.getBootstrapServers(), group))) {
            consumer.subscribe(List.of(connection.getTopic()));
            System.out.printf("listening   on %s as consumer group %s (Ctrl-C to stop)%n", connection.getTopic(), group);
            new Listener(current, group, System.out, Instant.now()).run(consumer,
                    runFor == null ? Instant.MAX : Instant.now().plus(runFor), () -> healthCheck(api), HEALTH_CHECK_EVERY);
        }
        exit(0, "ran for " + runFor);
    }

    /**
     * The app's destination from its settings, or null to rely on the one the API has on file. One without the other is
     * a mistake, not a choice.
     */
    public static Destination destination(Properties cfg) {
        String topic = cfg.getProperty(DESTINATION_SETTINGS.get(0), "").trim();
        String credential = cfg.getProperty(DESTINATION_SETTINGS.get(1), "").trim();
        if (topic.isEmpty() != credential.isEmpty()) {
            throw new IllegalArgumentException("set both " + String.join(" and ", DESTINATION_SETTINGS)
                    + " (or neither, once the API has them)");
        }
        return topic.isEmpty() ? null : new Destination().topic(topic).credential(credential);
    }

    /**
     * GET /api/v1/connection: this app's registered destination and how to read it. 503 NOT_CONFIGURED is the
     * platform's (exit 6); anything else that isn't 200 is exit 3.
     */
    static Connection connect(SubscriptionsApi api) {
        try {
            return api.getConnection();
        } catch (ApiException e) {
            Refusal problem = Api.problem(e);
            exit(e.getCode() == 503 && "NOT_CONFIGURED".equals(problem.getCode()) ? 6 : 3,
                    problem.getCode() + ": " + problem.getMessage());
            return null;
        }
    }

    /**
     * Tokens for this app's topic from its own credential, with the first in hand before any Kafka client exists: a
     * refusal is this ERROR line (no ACCESS on the credential), not a Kafka login failure that hides it.
     */
    static EventHubs.Tokens topicTokens(WorkspaceClient workspace, Connection connection) {
        String credential = connection.getCredential();
        if (credential == null || credential.isBlank()) {
            exit(6, "the API has no destination for this app yet: declare with " + String.join(" and ", DESTINATION_SETTINGS));
        }
        var tokens = EventHubs.useCredential(workspace, credential, connection.getTokenScope());
        try {
            tokens.get();
        } catch (DatabricksError e) {
            exit(6, "Unity Catalog won't issue a token from " + credential + ": " + firstLine(e.getMessage())
                    + " (this identity needs ACCESS on its own service credential)");
        }
        return tokens;
    }

    /** While listening: warn (don't stop) if the hub has stopped, or the API can't be reached for a moment. */
    static void healthCheck(SubscriptionsApi api) {
        try {
            Status now = api.getStatus(0);
            if (now.getState() == StateEnum.HUB_STALE) {
                System.out.printf("WARNING     %s: are the subscription hub pipelines running?%n", now.getProblems());
            }
        } catch (ApiException | RuntimeException e) {
            System.out.printf("WARNING     health check failed (%s); still listening%n", e.getMessage());
        }
    }

    static void exit(int code, String message) {
        System.out.println((code == 0 ? "done        " : "ERROR       ") + message);
        System.exit(code);
    }

    public static String firstLine(String s) {
        return s == null ? "" : s.strip().lines().findFirst().orElse("");
    }

    // ---------------------------------------------------------------------------------------------------------------
    /**
     * With a profile: from that profile only, OAuth M2M for a service principal (DATABRICKS_* environment variables
     * would otherwise take precedence; a user's profile signs in its own way, e.g. databricks-cli). Without one: the
     * ambient identity, e.g. a workspace job's run-as service principal. It must be the identity the settings name: a
     * service principal (the default), whose user name is its application ID, or with identity=user, a person.
     */
    static WorkspaceClient signIn(Properties cfg) {
        String who = identity(cfg);
        var workspace = new WorkspaceClient(signInConfig(cfg));
        var me = workspace.currentUser().me(new MeRequest());
        String problem = identityProblem(who, me.getUserName(), cfg.getProperty("databricks.profile", "").trim());
        if (problem != null) exit(5, problem);
        System.out.printf("signed in   as %s (%s)%s%n", me.getDisplayName(), me.getUserName(),
                "user".equals(who) ? " as a user" : "");
        return workspace;
    }

    /** How signIn signs in: the profile, pinned to OAuth M2M unless identity=user; the ambient identity without one. */
    static DatabricksConfig signInConfig(Properties cfg) {
        String profile = cfg.getProperty("databricks.profile", "").trim();
        if (profile.isEmpty()) return new DatabricksConfig();
        var c = new DatabricksConfig().setProfile(profile);
        return "user".equals(identity(cfg)) ? c : c.setAuthType("oauth-m2m");
    }

    /** The identity setting: service_principal (the default) or user. */
    static String identity(Properties cfg) {
        String v = cfg.getProperty("identity", "").trim();
        if (v.isEmpty()) return IDENTITIES.get(0);
        if (!IDENTITIES.contains(v)) throw new IllegalArgumentException("identity: " + String.join(" or ", IDENTITIES) + ", not " + v);
        return v;
    }

    /** Why this sign-in isn't the identity the settings name, or null. Explicit both ways. */
    static String identityProblem(String who, String userName, String profile) {
        String check = profile == null || profile.isEmpty() ? "" : ": check profile " + profile;
        if ("user".equals(who) && isServicePrincipal(userName)) {
            return "signed in as " + userName + ", a service principal, but identity=user" + check + " (drop identity=user)";
        }
        if (!"user".equals(who) && !isServicePrincipal(userName)) {
            return "signed in as " + userName + ", not a service principal" + check + " (to run as yourself, set identity=user)";
        }
        return null;
    }

    public static boolean isServicePrincipal(String userName) {
        return userName != null && userName.matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    }

    /** --duration=40 (seconds, as the Python example) or --duration=PT1M30S; null when absent. */
    static Duration duration(List<String> argv) {
        return argv.stream().filter(a -> a.startsWith("--duration=")).findFirst().map(a -> {
            String v = a.substring("--duration=".length());
            try {
                return v.matches("\\d+") ? Duration.ofSeconds(Long.parseLong(v)) : Duration.parse(v);
            } catch (java.time.format.DateTimeParseException e) {
                throw new IllegalArgumentException("--duration: seconds or PT1M30S, not " + v);
            }
        }).orElse(null);
    }

    /** The signed-in identity's Databricks OAuth token (the SDK refreshes it). */
    public static String bearer(WorkspaceClient workspace) {
        return workspace.config().authenticate().get("Authorization").replaceFirst("^Bearer ", "");
    }

    // ---------------------------------------------------------------------------------------------------------------
    /** The settings file plus key=value arguments (which win). Refuses secrets: they belong in the CLI profile. */
    static Properties settings(List<String> argv) throws IOException {
        Path named = argv.stream().filter(a -> a.endsWith(".properties")).map(Path::of).findFirst().orElse(null);
        Path file = settingsFile(named, appHome() == null ? List.of(Path.of(""))
                : List.of(Path.of(""), appHome(), appHome().getParent()));
        var p = new Properties();
        if (file != null) {
            if (!Files.exists(file)) throw new IllegalArgumentException(file + " not found");
            try (InputStream in = Files.newInputStream(file)) {
                p.load(in);
            }
        }
        for (String a : argv) {
            int i = a.indexOf('=');
            if (i > 0 && !a.startsWith("--")) p.setProperty(a.substring(0, i).trim(), a.substring(i + 1).trim());
        }
        for (String key : p.stringPropertyNames()) {
            if (key.toLowerCase().contains("secret") || key.toLowerCase().contains("password")) {
                throw new IllegalArgumentException(key + ": keep secrets in the Databricks CLI profile, not here");
            }
        }
        return p;
    }

    /** The named file, else the first directory with subscriber.properties or exactly one file in apps/; else null. */
    static Path settingsFile(Path named, List<Path> dirs) throws IOException {
        if (named != null) return named;
        for (Path dir : dirs) {
            if (Files.exists(dir.resolve("subscriber.properties"))) return dir.resolve("subscriber.properties");
            Path apps = dir.resolve("apps");
            if (!Files.isDirectory(apps)) continue;
            try (var files = Files.list(apps)) {
                var found = files.filter(f -> f.toString().endsWith(".properties")).sorted().toList();
                if (found.size() == 1) return found.get(0);
                if (found.size() > 1) throw new IllegalArgumentException("several apps in " + apps + ": name one, e.g. " + found.get(0));
            }
        }
        return null;
    }

    /** The Subscription API's URL: api.url if set, else the URL of the Databricks App named api.app (CAN_USE can read it). */
    static String apiUrl(WorkspaceClient workspace, Properties cfg) {
        String url = cfg.getProperty("api.url", "").trim();
        if (!url.isEmpty()) return url;
        String name = required(cfg, "api.app");
        try {
            url = workspace.apps().get(name).getUrl();
        } catch (DatabricksError e) {
            exit(6, "can't find the Subscription API app " + name + ": " + firstLine(e.getMessage())
                    + " (it needs CAN USE on the App)");
        }
        if (url == null || url.isBlank()) exit(4, "the Subscription API app " + name + " has no URL yet (not deployed?)");
        return url;
    }

    public static String required(Properties p, String key) {
        String v = p.getProperty(key);
        if (v == null || v.isBlank()) throw new IllegalArgumentException("missing " + key + " (make registry writes it to apps/)");
        return v.trim();
    }

    /** The directory above the jar's target/ (examples/subscribers/java), or null when it isn't a local build (e.g. a job). */
    private static Path appHome() {
        try {
            Path jar = Path.of(App.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            Path target = jar.getParent();
            return target != null && "target".equals(String.valueOf(target.getFileName())) ? target.getParent() : null;
        } catch (Exception e) {
            return null;
        }
    }
}
