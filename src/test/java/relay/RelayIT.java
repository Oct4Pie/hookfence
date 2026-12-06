package relay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RelayIT {
    private static final Network NETWORK = Network.newNetwork();
    private static final String TOPIC = "relay.integration";
    private static final String GROUP = "relay-integration";
    private static final String KEY = "tenant-test";
    private static final String ADMIN = "admin-test";
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static GenericContainer<?> worker;

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("relay").withUsername("relay").withPassword("integration-db")
            .withNetwork(NETWORK).withNetworkAliases("postgres");

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7-alpine")
            .withExposedPorts(6379).withNetwork(NETWORK).withNetworkAliases("redis");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1")
            .withEnv("KAFKA_NUM_PARTITIONS", "1");

    @Container
    static final GenericContainer<?> RECEIVER = new GenericContainer<>("python:3.13-slim")
            .withNetwork(NETWORK).withNetworkAliases("receiver").withExposedPorts(8090)
            .withCopyFileToContainer(MountableFile.forHostPath(Path.of("scripts/receiver.py")), "/receiver.py")
            .withCommand("python", "/receiver.py").waitingFor(Wait.forHttp("/health"));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.data.redis.url", () -> "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> GROUP);
        registry.add("relay.kafka-topic", () -> TOPIC);
        registry.add("relay.kafka-enabled", () -> true);
        registry.add("relay.workers", () -> 0);
        registry.add("relay.tenant-keys", () -> "demo=" + KEY + ",other=other-test");
        registry.add("relay.admin-key", () -> ADMIN);
        registry.add("relay.allow-private-http", () -> true);
        registry.add("management.server.port", () -> 0);
    }

    @LocalServerPort
    int port;

    @Autowired
    ObjectMapper mapper;

    @Autowired
    JdbcClient sql;

    @BeforeAll
    static void startWorker() {
        worker = newWorker();
        worker.start();
    }

    @AfterAll
    static void stopWorker() {
        if (worker != null) {
            worker.stop();
        }
    }

    @Test
    @Order(1)
    void hundredConcurrentRequestsConvergeToOneEventAndOneJob() throws Exception {
        endpoint("concurrency", "storm", 100, true);
        var gate = new CountDownLatch(1);
        var ready = new CountDownLatch(100);
        var requests = new ArrayList<java.util.concurrent.Future<String>>();
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 100; i++) {
                requests.add(callers.submit(() -> {
                    ready.countDown();
                    gate.await();
                    return publish("same-key", "storm").get("id").asText();
                }));
            }
            boolean allReady = ready.await(10, TimeUnit.SECONDS);
            gate.countDown();
            assertThat(allReady).isTrue();
            String eventId = requests.getFirst().get(30, TimeUnit.SECONDS);
            for (var request : requests) {
                assertThat(request.get(30, TimeUnit.SECONDS)).isEqualTo(eventId);
            }
            assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'same-key'")).isEqualTo(1);
            assertThat(sql.sql("SELECT count(*) FROM delivery WHERE event_id = :id")
                    .param("id", UUID.fromString(eventId)).query(Long.class).single()).isEqualTo(1);
        }
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(stats("concurrency").get("requests").asInt()).isEqualTo(1));
    }

    @Test
    @Order(2)
    void respectsRetryScheduleThenDeadLettersAndIsolatesTenants() throws Exception {
        String endpointId = endpoint("retry?status=500", "retry", 100, true);
        String event = publish("retry-key", "retry").get("id").asText();
        String delivery = awaitDelivery(event, "DEAD");
        var attempts = json(api("GET", "/deliveries/" + delivery + "/attempts", KEY, null, null), 200);
        assertThat(attempts.size()).isEqualTo(3);
        for (int i = 0; i < attempts.size(); i++) {
            JsonNode current = attempts.get(i);
            assertThat(current.get("responseCode").asInt()).isEqualTo(500);
            if (i < 2) {
                var finished = OffsetDateTime.parse(current.get("finishedAt").asText());
                var scheduled = OffsetDateTime.parse(current.get("retryAt").asText());
                long upper = 400L << i;
                assertThat(Duration.between(finished, scheduled).toMillis()).isBetween(upper / 2, upper);
                assertThat(OffsetDateTime.parse(attempts.get(i + 1).get("startedAt").asText())).isAfterOrEqualTo(scheduled);
            } else {
                assertThat(current.get("retryAt").isNull()).isTrue();
            }
        }
        assertThat(stats("retry").get("requests").asInt()).isEqualTo(3);
        assertThat(api("GET", "/endpoints/" + endpointId, "other-test", null, null).statusCode()).isEqualTo(404);
        assertThat(api("GET", "/deliveries/" + delivery + "/attempts", "other-test", null, null).statusCode()).isEqualTo(404);
        assertThat(api("POST", "/deliveries/" + delivery + "/replay", "other-test", "", null).statusCode()).isEqualTo(404);
        assertThat(api("POST", "/events", "other-test", "{\"tenant\":\"demo\",\"eventType\":\"retry\",\"payload\":{}}",
                "unauthorized").statusCode()).isEqualTo(403);
        assertThat(api("GET", "/deliveries", null, null, null).statusCode()).isEqualTo(401);
        var replay = json(api("POST", "/deliveries/" + delivery + "/replay", ADMIN, "", null), 202);
        assertThat(replay.get("id").asText()).isNotEqualTo(delivery);
        assertThat(replay.get("replayOf").asText()).isEqualTo(delivery);
        assertThat(json(api("GET", "/v3/api-docs", null, null, null), 200).get("paths").has("/events")).isTrue();
        String basic = "Basic " + Base64.getEncoder().encodeToString(("admin:" + ADMIN).getBytes(StandardCharsets.UTF_8));
        String detail = base() + "/admin/deliveries/" + delivery;
        var page = HTTP.send(HttpRequest.newBuilder(URI.create(detail))
                .header("Authorization", basic).GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(page.statusCode()).isEqualTo(200);
        assertThat(page.body()).contains("Replay as a new delivery", "500");
        String cookie = page.headers().firstValue("Set-Cookie").orElseThrow().split(";", 2)[0];
        var csrf = Pattern.compile("name=\"_csrf\" value=\"([^\"]+)\"").matcher(page.body());
        assertThat(csrf.find()).isTrue();
        var adminPost = HttpRequest.newBuilder(URI.create(detail + "/replay"))
                .header("Authorization", basic).header("Cookie", cookie)
                .header("Content-Type", "application/x-www-form-urlencoded");
        assertThat(HTTP.send(adminPost.POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(403);
        var uiReplay = HTTP.send(adminPost.POST(HttpRequest.BodyPublishers.ofString("_csrf=" + csrf.group(1))).build(),
                HttpResponse.BodyHandlers.discarding());
        assertThat(uiReplay.statusCode()).isEqualTo(302);
        assertThat(uiReplay.headers().firstValue("Location").orElseThrow()).contains("/admin/deliveries/")
                .doesNotEndWith(delivery);
    }

    @Test
    @Order(3)
    void disableParksNewJobsUntilReenabledAndDeletionCancelsParkedWork() throws Exception {
        String endpoint = endpoint("disabled?status=500", "disable", 100, true);
        for (int i = 0; i < 2; i++) {
            publish("disable-" + i, "disable");
        }
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(
                json(api("GET", "/endpoints/" + endpoint, KEY, null, null), 200).get("enabled").asBoolean()).isFalse());
        String parked = publish("parked", "disable").get("id").asText();
        var jobs = json(api("GET", "/deliveries?eventId=" + parked, KEY, null, null), 200);
        assertThat(jobs.get(0).get("state").asText()).isEqualTo("PENDING");
        assertThat(jobs.get(0).get("attempts").asInt()).isZero();
        var updated = json(api("PUT", "/endpoints/" + endpoint, KEY, endpointBody("recovered", "disable", 100, true), null), 200);
        assertThat(updated.get("enabled").asBoolean()).isTrue();
        awaitDelivery(parked, "SUCCEEDED");

        String deletedEndpoint = endpoint("deleted", "delete", 100, false);
        String cancelled = publish("delete", "delete").get("id").asText();
        assertThat(api("DELETE", "/endpoints/" + deletedEndpoint, KEY, null, null).statusCode()).isEqualTo(204);
        awaitDelivery(cancelled, "CANCELLED");
        assertThat(stats("deleted").get("requests").asInt()).isZero();
    }

    @Test
    @Order(4)
    void redisQuotaDefersWithoutBurningAttempts() throws Exception {
        String endpoint = endpoint("quota", "quota", 1, true);
        for (int i = 0; i < 4; i++) {
            publish("quota-" + i, "quota");
        }
        await().atMost(Duration.ofSeconds(12)).untilAsserted(() ->
                assertThat(stats("quota").get("requests").asInt()).isEqualTo(4));
        var arrivals = stats("quota").get("arrivals");
        assertThat(arrivals.get(3).asDouble() - arrivals.get(0).asDouble()).isGreaterThan(1.8);
        await().untilAsserted(() -> {
            var jobs = json(api("GET", "/deliveries?endpointId=" + endpoint + "&state=SUCCEEDED", KEY, null, null), 200);
            assertThat(jobs.size()).isEqualTo(4);
            jobs.forEach(job -> assertThat(job.get("attempts").asInt()).isEqualTo(1));
        });
    }

    @Test
    @Order(5)
    void kafkaCommitsOffsetOnlyAfterPostgresAcceptsAndDeduplicatesAcrossSources() throws Exception {
        endpoint("kafka", "kafka", 100, true);
        var partition = new TopicPartition(TOPIC, 0);
        String message = "{\"tenant\":\"demo\",\"idempotencyKey\":\"kafka-key\",\"eventType\":\"kafka\",\"payload\":{}}";
        try (var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
             var producer = new KafkaProducer<>(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()),
                     new StringSerializer(), new StringSerializer())) {
            if (!admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(TOPIC)) {
                admin.createTopics(java.util.List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            }
            // The sequence advances on each insert attempt even when the transaction rolls back.
            sql.sql("CREATE SEQUENCE ingest_probe").update();
            sql.sql("""
                    CREATE FUNCTION refuse_kafka_event() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.idempotency_key = 'kafka-key' THEN
                            PERFORM nextval('ingest_probe');
                            RAISE EXCEPTION 'forced ingest failure';
                        END IF;
                        RETURN NEW;
                    END $$
                    """).update();
            sql.sql("CREATE TRIGGER kafka_probe BEFORE INSERT ON event FOR EACH ROW EXECUTE FUNCTION refuse_kafka_event()").update();
            try {
                producer.send(new ProducerRecord<>(TOPIC, message)).get(10, TimeUnit.SECONDS);
                await().atMost(Duration.ofSeconds(25)).untilAsserted(() -> assertThat(sql.sql(
                        "SELECT is_called FROM ingest_probe").query(Boolean.class).single()).isTrue());
                assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'kafka-key'")).isZero();
                assertThat(admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                        .get(10, TimeUnit.SECONDS)).doesNotContainKey(partition);
            } finally {
                sql.sql("DROP TRIGGER kafka_probe ON event").update();
                sql.sql("DROP FUNCTION refuse_kafka_event()").update();
                sql.sql("DROP SEQUENCE ingest_probe").update();
            }
            await().atMost(Duration.ofSeconds(25)).untilAsserted(() -> assertThat(
                    admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                            .get(5, TimeUnit.SECONDS)).containsKey(partition));
            String original = sql.sql("SELECT id FROM event WHERE idempotency_key = 'kafka-key'")
                    .query(UUID.class).single().toString();
            assertThat(publish("kafka-key", "different").get("id").asText()).isEqualTo(original);
            producer.send(new ProducerRecord<>(TOPIC, message)).get(10, TimeUnit.SECONDS);
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(
                    admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                            .get(5, TimeUnit.SECONDS).get(partition).offset()).isEqualTo(2));
            awaitDelivery(original, "SUCCEEDED");
            assertThat(stats("kafka").get("requests").asInt()).isEqualTo(1);
        }
    }

    @Test
    @Order(6)
    void outboxInsertFailureRollsBackEventAndLeavesIdempotencyKeyReusable() throws Exception {
        String endpointId = endpoint("atomic", "atomic", 100, true);
        sql.sql("ALTER TABLE delivery ADD CONSTRAINT test_refuse_job CHECK (endpoint_id <> '"
                + UUID.fromString(endpointId) + "'::uuid) NOT VALID").update();
        try {
            var failed = api("POST", "/events", KEY, "{\"eventType\":\"atomic\",\"payload\":{}}", "atomic-key");
            assertThat(failed.statusCode()).isEqualTo(500);
            assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'atomic-key'")).isZero();
        } finally {
            sql.sql("ALTER TABLE delivery DROP CONSTRAINT test_refuse_job").update();
        }
        var accepted = publish("atomic-key", "atomic");
        assertThat(accepted.get("deliveryCount").asInt()).isEqualTo(1);
        awaitDelivery(accepted.get("id").asText(), "SUCCEEDED");
    }

    @Test
    @Order(7)
    void successHeadersAreFinalEvenWhenResponseBodyStalls() throws Exception {
        endpoint("slow-body?slowBody=20", "slow-body", 100, true);
        String event = publish("slow-body-key", "slow-body").get("id").asText();
        String attemptPath = "/deliveries/" + awaitDelivery(event, "SUCCEEDED") + "/attempts";
        var attempts = json(api("GET", attemptPath, KEY, null, null), 200);
        assertThat(attempts.size()).isEqualTo(1);
        JsonNode attempt = attempts.get(0);
        assertThat(attempt.get("responseCode").asInt()).isEqualTo(200);
        assertThat(Duration.between(OffsetDateTime.parse(attempt.get("startedAt").asText()),
                OffsetDateTime.parse(attempt.get("finishedAt").asText()))).isLessThan(Duration.ofSeconds(5));
        assertThat(stats("slow-body").get("requests").asInt()).isEqualTo(1);
    }

    @Test
    @Order(8)
    void killWorkerAfterReceiverSideEffectThenRecoverSameIdWithoutDuplicateEffect() throws Exception {
        endpoint("chaos?firstHold=30", "chaos", 100, true);
        String event = publish("chaos-key", "chaos").get("id").asText();
        String delivery = awaitDelivery(event, "LEASED");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(stats("chaos").get("sideEffects").asInt()).isEqualTo(1));
        DockerClientFactory.instance().client().killContainerCmd(worker.getContainerId()).withSignal("KILL").exec();
        worker.stop();
        worker = newWorker();
        worker.start();
        assertThat(awaitDelivery(event, "SUCCEEDED")).isEqualTo(delivery);
        var stats = stats("chaos");
        assertThat(stats.get("requests").asInt()).isEqualTo(2);
        assertThat(stats.get("duplicates").asInt()).isEqualTo(1);
        assertThat(stats.get("sideEffects").asInt()).isEqualTo(1);
        assertThat(stats.get("ids").get(0).asText()).isEqualTo(delivery);
        var attempts = json(api("GET", "/deliveries/" + delivery + "/attempts", KEY, null, null), 200);
        assertThat(attempts.get(0).get("outcome").asText()).isEqualTo("LEASE_EXPIRED");
        assertThat(attempts.get(1).get("outcome").asText()).isEqualTo("SUCCESS");
    }

    @Test
    void rejectsTrailingJsonAndLeavesTheKeyReusable() throws Exception {
        String event = "{\"eventType\":\"trailing-json\",\"payload\":{}}";
        assertThat(api("POST", "/events", KEY, event + " {}", "trailing-json").statusCode()).isEqualTo(400);
        assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'trailing-json'")).isZero();
        assertThat(publish("trailing-json", "corrected").get("eventType").asText()).isEqualTo("corrected");
    }

    private static GenericContainer<?> newWorker() {
        return new GenericContainer<>("eclipse-temurin:21-jre")
                .withNetwork(NETWORK).withExposedPorts(8081)
                .withCopyFileToContainer(MountableFile.forHostPath(Path.of("target/relay.jar")), "/relay.jar")
                .withEnv(Map.ofEntries(Map.entry("DB_URL", "jdbc:postgresql://postgres:5432/relay"),
                        Map.entry("DB_USER", "relay"), Map.entry("DB_PASSWORD", "integration-db"),
                        Map.entry("REDIS_URL", "redis://redis:6379"), Map.entry("RELAY_ALLOW_PRIVATE_HTTP", "true"),
                        Map.entry("RELAY_API_ENABLED", "false"), Map.entry("RELAY_WORKERS", "4"),
                        Map.entry("RELAY_TIMEOUT", "10s"), Map.entry("RELAY_LEASE", "12s"),
                        Map.entry("RELAY_INITIAL_BACKOFF", "400ms"), Map.entry("RELAY_MAX_ATTEMPTS", "3"),
                        Map.entry("RELAY_DISABLE_AFTER", "4"), Map.entry("RELAY_POLL_MS", "45")))
                .withCommand("java", "-jar", "/relay.jar").waitingFor(Wait.forHttp("/actuator/health/readiness")
                        .forPort(8081).withStartupTimeout(Duration.ofSeconds(90)));
    }

    private String awaitDelivery(String event, String state) throws Exception {
        String path = "/deliveries?eventId=" + event + "&state=" + state;
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(json(api("GET", path, KEY, null, null), 200).size()).isEqualTo(1));
        return json(api("GET", path, KEY, null, null), 200).get(0).get("id").asText();
    }

    private JsonNode stats(String name) throws Exception {
        String url = "http://" + RECEIVER.getHost() + ":" + RECEIVER.getMappedPort(8090) + "/stats/" + name;
        return json(HTTP.send(HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString()), 200);
    }

    private String endpoint(String target, String type, int rate, boolean enabled) throws Exception {
        var endpoint = json(api("POST", "/endpoints", KEY, endpointBody(target, type, rate, enabled), null), 201);
        assertThat(endpoint.get("signingSecret").asText()).hasSize(43);
        return endpoint.get("endpoint").get("id").asText();
    }

    private String endpointBody(String target, String type, int rate, boolean enabled) {
        return """
                {"url":"http://receiver:8090/hook/%s","enabled":%s,"ratePerSecond":%d,"subscriptions":["%s"]}
                """.formatted(target, enabled, rate, type);
    }

    private JsonNode publish(String key, String type) throws Exception {
        return json(api("POST", "/events", KEY, """
                {"eventType":"%s","payload":{"test":true}}
                """.formatted(type), key), 202);
    }

    private long count(String query) {
        return sql.sql(query).query(Long.class).single();
    }

    private HttpResponse<String> api(String method, String path, String key, String body, String idempotency)
            throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base() + path)).timeout(Duration.ofSeconds(20))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (body != null) {
            request.header("Content-Type", "application/json");
        }
        if (key != null) {
            request.header("X-API-Key", key);
        }
        if (idempotency != null) {
            request.header("Idempotency-Key", idempotency);
        }
        return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode json(HttpResponse<String> response, int status) throws Exception {
        assertThat(response.statusCode()).as("Response body: %s", response.body()).isEqualTo(status);
        return mapper.readTree(response.body());
    }

    private String base() {
        return "http://localhost:" + port;
    }
}
