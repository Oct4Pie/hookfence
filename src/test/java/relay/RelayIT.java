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
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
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
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.annotation.DirtiesContext;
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
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RelayIT {
  private static final Network NETWORK = Network.newNetwork();
  private static final String TOPIC = "relay.integration";
  private static final String GROUP = "relay-integration";
  private static final String KEY = "tenant-test";
  private static final String ADMIN = "admin-test";
  private static final HttpClient HTTP =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
  private static GenericContainer<?> worker;

  @Container
  static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:16-alpine")
          .withDatabaseName("relay")
          .withUsername("relay")
          .withPassword("integration-db")
          .withNetwork(NETWORK)
          .withNetworkAliases("postgres");

  @Container
  static final GenericContainer<?> REDIS =
      new GenericContainer<>("redis:7-alpine")
          .withExposedPorts(6379)
          .withNetwork(NETWORK)
          .withNetworkAliases("redis");

  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer("apache/kafka:3.9.1")
          // The container can try to execute its generated launcher while Docker is still copying
          // it.
          .withStartupAttempts(3)
          .withEnv("KAFKA_NUM_PARTITIONS", "1");

  @Container
  static final GenericContainer<?> RECEIVER =
      new GenericContainer<>("python:3.13-slim")
          .withNetwork(NETWORK)
          .withNetworkAliases("receiver")
          .withExposedPorts(8090)
          .withCopyFileToContainer(
              MountableFile.forHostPath(Path.of("scripts/receiver.py")), "/receiver.py")
          .withCommand("python", "/receiver.py")
          .waitingFor(Wait.forHttp("/health"));

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add(
        "spring.data.redis.url",
        () -> "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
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

  @LocalServerPort int port;

  @LocalManagementPort int managementPort;

  @Autowired ObjectMapper mapper;

  @Autowired JdbcClient sql;

  @Autowired KafkaListenerEndpointRegistry listeners;

  @Autowired UserDetailsService adminUsers;

  @Autowired PasswordEncoder adminPasswordEncoder;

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
  void deduplicatesConcurrentEvents() throws Exception {
    endpoint("concurrency", "storm", 100, true);
    var gate = new CountDownLatch(1);
    var ready = new CountDownLatch(100);
    var requests = new ArrayList<java.util.concurrent.Future<String>>();
    try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
      for (int i = 0; i < 100; i++) {
        requests.add(
            callers.submit(
                () -> {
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
      assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'same-key'"))
          .isEqualTo(1);
      assertThat(
              sql.sql("SELECT count(*) FROM delivery WHERE event_id = :id")
                  .param("id", UUID.fromString(eventId))
                  .query(Long.class)
                  .single())
          .isEqualTo(1);
    }
    await()
        .atMost(Duration.ofSeconds(15))
        .untilAsserted(() -> assertThat(stats("concurrency").get("requests").asInt()).isEqualTo(1));
  }

  @Test
  @Order(2)
  void retriesThenDeadLetters() throws Exception {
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
        assertThat(OffsetDateTime.parse(attempts.get(i + 1).get("startedAt").asText()))
            .isAfterOrEqualTo(scheduled);
      } else {
        assertThat(current.get("retryAt").isNull()).isTrue();
      }
    }
    assertThat(stats("retry").get("requests").asInt()).isEqualTo(3);
    assertThat(api("GET", "/endpoints/" + endpointId, "other-test", null, null).statusCode())
        .isEqualTo(404);
    assertThat(
            api("GET", "/deliveries/" + delivery + "/attempts", "other-test", null, null)
                .statusCode())
        .isEqualTo(404);
    assertThat(
            api("POST", "/deliveries/" + delivery + "/replay", "other-test", "", null).statusCode())
        .isEqualTo(404);
    assertThat(
            api(
                    "POST",
                    "/events",
                    "other-test",
                    "{\"tenant\":\"demo\",\"eventType\":\"retry\",\"payload\":{}}",
                    "unauthorized")
                .statusCode())
        .isEqualTo(403);
    assertThat(api("GET", "/deliveries", null, null, null).statusCode()).isEqualTo(401);
    var replay = json(api("POST", "/deliveries/" + delivery + "/replay", ADMIN, "", null), 202);
    assertThat(replay.get("id").asText()).isNotEqualTo(delivery);
    assertThat(replay.get("replayOf").asText()).isEqualTo(delivery);
    assertThat(json(api("GET", "/v3/api-docs", null, null, null), 200).get("paths").has("/events"))
        .isTrue();
    String basic =
        "Basic "
            + Base64.getEncoder()
                .encodeToString(("admin:" + ADMIN).getBytes(StandardCharsets.UTF_8));
    String detail = base() + "/admin/deliveries/" + delivery;
    var page =
        HTTP.send(
            HttpRequest.newBuilder(URI.create(detail)).header("Authorization", basic).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertThat(page.statusCode()).isEqualTo(200);
    assertThat(page.body()).contains("Replay as a new delivery", "500");
    String cookie = page.headers().firstValue("Set-Cookie").orElseThrow().split(";", 2)[0];
    var csrf = Pattern.compile("name=\"_csrf\" value=\"([^\"]+)\"").matcher(page.body());
    assertThat(csrf.find()).isTrue();
    var adminPost =
        HttpRequest.newBuilder(URI.create(detail + "/replay"))
            .header("Authorization", basic)
            .header("Cookie", cookie)
            .header("Content-Type", "application/x-www-form-urlencoded");
    assertThat(
            HTTP.send(
                    adminPost.POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.discarding())
                .statusCode())
        .isEqualTo(403);
    var uiReplay =
        HTTP.send(
            adminPost.POST(HttpRequest.BodyPublishers.ofString("_csrf=" + csrf.group(1))).build(),
            HttpResponse.BodyHandlers.discarding());
    assertThat(uiReplay.statusCode()).isEqualTo(302);
    assertThat(uiReplay.headers().firstValue("Location").orElseThrow())
        .contains("/admin/deliveries/")
        .doesNotEndWith(delivery);
  }

  @Test
  @Order(3)
  void parksDisabledAndCancelsDeletedJobs() throws Exception {
    String endpoint = endpoint("disabled?status=500", "disable", 100, true);
    for (int i = 0; i < 2; i++) {
      publish("disable-" + i, "disable");
    }
    await()
        .atMost(Duration.ofSeconds(15))
        .untilAsserted(
            () ->
                assertThat(
                        json(api("GET", "/endpoints/" + endpoint, KEY, null, null), 200)
                            .get("enabled")
                            .asBoolean())
                    .isFalse());
    String parked = publish("parked", "disable").get("id").asText();
    var jobs = json(api("GET", "/deliveries?eventId=" + parked, KEY, null, null), 200);
    assertThat(jobs.get(0).get("state").asText()).isEqualTo("PENDING");
    assertThat(jobs.get(0).get("attempts").asInt()).isZero();
    var updated =
        json(
            api(
                "PUT",
                "/endpoints/" + endpoint,
                KEY,
                endpointBody("recovered", "disable", 100, true),
                null),
            200);
    assertThat(updated.get("enabled").asBoolean()).isTrue();
    awaitDelivery(parked, "SUCCEEDED");

    String deletedEndpoint = endpoint("deleted", "delete", 100, false);
    String cancelled = publish("delete", "delete").get("id").asText();
    assertThat(api("DELETE", "/endpoints/" + deletedEndpoint, KEY, null, null).statusCode())
        .isEqualTo(204);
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
    await()
        .atMost(Duration.ofSeconds(12))
        .untilAsserted(() -> assertThat(stats("quota").get("requests").asInt()).isEqualTo(4));
    var arrivals = stats("quota").get("arrivals");
    assertThat(arrivals.get(3).asDouble() - arrivals.get(0).asDouble()).isGreaterThan(1.8);
    await()
        .untilAsserted(
            () -> {
              var jobs =
                  json(
                      api(
                          "GET",
                          "/deliveries?endpointId=" + endpoint + "&state=SUCCEEDED",
                          KEY,
                          null,
                          null),
                      200);
              assertThat(jobs.size()).isEqualTo(4);
              jobs.forEach(job -> assertThat(job.get("attempts").asInt()).isEqualTo(1));
            });
  }

  @Test
  @Order(5)
  void commitsKafkaOffsetAfterAcceptingEvent() throws Exception {
    endpoint("kafka", "kafka", 100, true);
    var partition = new TopicPartition(TOPIC, 0);
    String message =
        "{\"tenant\":\"demo\",\"idempotencyKey\":\"kafka-key\",\"eventType\":\"kafka\",\"payload\":{}}";
    try (var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
        var producer =
            new KafkaProducer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers(), "compression.type", "lz4"),
                new StringSerializer(),
                new StringSerializer());
        var duplicate =
            new KafkaProducer<>(
                Map.of(
                    "bootstrap.servers", KAFKA.getBootstrapServers(), "compression.type", "snappy"),
                new StringSerializer(),
                new StringSerializer())) {
      ensureTopic(admin);
      // The sequence advances on each insert attempt even when the transaction rolls back.
      sql.sql("CREATE SEQUENCE ingest_probe").update();
      sql.sql(
              """
              CREATE FUNCTION refuse_kafka_event() RETURNS trigger LANGUAGE plpgsql AS $$
              BEGIN
                  IF NEW.idempotency_key = 'kafka-key' THEN
                      PERFORM nextval('ingest_probe');
                      RAISE EXCEPTION 'forced ingest failure';
                  END IF;
                  RETURN NEW;
              END $$
              """)
          .update();
      sql.sql(
              "CREATE TRIGGER kafka_probe BEFORE INSERT ON event FOR EACH ROW EXECUTE FUNCTION"
                  + " refuse_kafka_event()")
          .update();
      try {
        producer.send(new ProducerRecord<>(TOPIC, message)).get(10, TimeUnit.SECONDS);
        await()
            .atMost(Duration.ofSeconds(25))
            .untilAsserted(
                () ->
                    assertThat(
                            sql.sql("SELECT is_called FROM ingest_probe")
                                .query(Boolean.class)
                                .single())
                        .isTrue());
        assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'kafka-key'"))
            .isZero();
        assertThat(
                admin
                    .listConsumerGroupOffsets(GROUP)
                    .partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS))
            .doesNotContainKey(partition);
      } finally {
        sql.sql("DROP TRIGGER kafka_probe ON event").update();
        sql.sql("DROP FUNCTION refuse_kafka_event()").update();
        sql.sql("DROP SEQUENCE ingest_probe").update();
      }
      await()
          .atMost(Duration.ofSeconds(25))
          .untilAsserted(
              () ->
                  assertThat(
                          admin
                              .listConsumerGroupOffsets(GROUP)
                              .partitionsToOffsetAndMetadata()
                              .get(5, TimeUnit.SECONDS))
                      .containsKey(partition));
      String original =
          sql.sql("SELECT id FROM event WHERE idempotency_key = 'kafka-key'")
              .query(UUID.class)
              .single()
              .toString();
      assertThat(publish("kafka-key", "different").get("id").asText()).isEqualTo(original);
      duplicate.send(new ProducerRecord<>(TOPIC, message)).get(10, TimeUnit.SECONDS);
      await()
          .atMost(Duration.ofSeconds(15))
          .untilAsserted(
              () ->
                  assertThat(
                          admin
                              .listConsumerGroupOffsets(GROUP)
                              .partitionsToOffsetAndMetadata()
                              .get(5, TimeUnit.SECONDS)
                              .get(partition)
                              .offset())
                      .isEqualTo(2));
      awaitDelivery(original, "SUCCEEDED");
      assertThat(stats("kafka").get("requests").asInt()).isEqualTo(1);
    }
  }

  @Test
  @Order(6)
  void rollsBackEventOnEnqueueFailure() throws Exception {
    String endpointId = endpoint("atomic", "atomic", 100, true);
    sql.sql(
            "ALTER TABLE delivery ADD CONSTRAINT test_refuse_job CHECK (endpoint_id <> '"
                + UUID.fromString(endpointId)
                + "'::uuid) NOT VALID")
        .update();
    try {
      var failed =
          api("POST", "/events", KEY, "{\"eventType\":\"atomic\",\"payload\":{}}", "atomic-key");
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
  void acceptsSuccessWithStalledBody() throws Exception {
    endpoint("slow-body?slowBody=20", "slow-body", 100, true);
    String event = publish("slow-body-key", "slow-body").get("id").asText();
    String attemptPath = "/deliveries/" + awaitDelivery(event, "SUCCEEDED") + "/attempts";
    var attempts = json(api("GET", attemptPath, KEY, null, null), 200);
    assertThat(attempts.size()).isEqualTo(1);
    JsonNode attempt = attempts.get(0);
    assertThat(attempt.get("responseCode").asInt()).isEqualTo(200);
    assertThat(
            Duration.between(
                OffsetDateTime.parse(attempt.get("startedAt").asText()),
                OffsetDateTime.parse(attempt.get("finishedAt").asText())))
        .isLessThan(Duration.ofSeconds(5));
    assertThat(stats("slow-body").get("requests").asInt()).isEqualTo(1);
  }

  @Test
  @Order(8)
  void recoversLeaseAfterWorkerKill() throws Exception {
    endpoint("chaos?firstHold=30", "chaos", 100, true);
    String event = publish("chaos-key", "chaos").get("id").asText();
    String delivery = awaitDelivery(event, "LEASED");
    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(() -> assertThat(stats("chaos").get("sideEffects").asInt()).isEqualTo(1));
    DockerClientFactory.instance()
        .client()
        .killContainerCmd(worker.getContainerId())
        .withSignal("KILL")
        .exec();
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
  void rejectsTrailingJson() throws Exception {
    String event = "{\"eventType\":\"trailing-json\",\"payload\":{}}";
    assertThat(api("POST", "/events", KEY, event + " {}", "trailing-json").statusCode())
        .isEqualTo(400);
    assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'trailing-json'"))
        .isZero();
    assertThat(publish("trailing-json", "corrected").get("eventType").asText())
        .isEqualTo("corrected");
  }

  @Test
  void duplicateKeepsOriginalEventAndJobs() throws Exception {
    String type = "snapshot";
    String endpoint = endpoint("snapshot-first", type, 100, true);
    var original = publish("snapshot-key", type);
    String event = original.get("id").asText();
    String delivery = awaitDelivery(event, "SUCCEEDED");

    endpoint("snapshot-second", type, 100, false);
    endpoint("snapshot-third", type, 100, false);
    json(
        api(
            "PUT",
            "/endpoints/" + endpoint,
            KEY,
            endpointBody("snapshot-first", "unsubscribed", 100, false),
            null),
        200);
    var replay = json(api("POST", "/deliveries/" + delivery + "/replay", KEY, null, null), 202);
    assertThat(replay.get("eventId").asText()).isEqualTo(event);
    assertThat(replay.get("id").asText()).isNotEqualTo(delivery);

    var duplicate =
        json(
            api(
                "POST",
                "/events",
                KEY,
                """
                {"eventType":"snapshot","payload":{"changed":true}}
                """,
                "snapshot-key"),
            202);
    assertThat(duplicate).isEqualTo(original);
    assertThat(original.get("deliveryCount").asInt()).isOne();
    assertThat(
            sql.sql("SELECT payload::text FROM event WHERE id = :id")
                .param("id", UUID.fromString(event))
                .query(String.class)
                .single())
        .isEqualTo("{\"test\": true}");
    var jobs = json(api("GET", "/deliveries?eventId=" + event, KEY, null, null), 200);
    assertThat(jobs)
        .hasSize(2)
        .allSatisfy(job -> assertThat(job.get("endpointId").asText()).isEqualTo(endpoint));
  }

  @Test
  void isolatesTenantResources() throws Exception {
    String type = "isolation";
    String endpoint = endpoint("isolation", type, 1, false);
    String endpointPath = "/endpoints/" + endpoint;
    String original = publish("shared-tenant-key", type).get("id").asText();
    String ownJob = awaitDelivery(original, "PENDING");
    String jobPath = "/deliveries/" + ownJob;

    String other = "other-test";
    var foreign =
        json(
            api(
                "POST",
                "/events",
                other,
                """
                {"eventType":"isolation","payload":{"other":true}}
                """,
                "shared-tenant-key"),
            202);
    assertThat(foreign.get("id").asText()).isNotEqualTo(original);
    assertThat(foreign.get("deliveryCount").asInt()).isZero();
    assertThat(json(api("GET", "/endpoints", other, null, null), 200)).isEmpty();
    assertThat(json(api("GET", "/deliveries?endpointId=" + endpoint, other, null, null), 200))
        .isEmpty();
    assertThat(json(api("GET", "/deliveries?eventId=" + original, other, null, null), 200))
        .isEmpty();
    assertThat(api("GET", "/deliveries?tenant=demo", other, null, null).statusCode())
        .isEqualTo(403);
    assertThat(api("GET", jobPath + "/attempts?tenant=demo", other, null, null).statusCode())
        .isEqualTo(403);
    assertThat(
            api("PUT", endpointPath, other, endpointBody("isolation", type, 100, true), null)
                .statusCode())
        .isEqualTo(404);
    assertThat(api("DELETE", endpointPath, other, null, null).statusCode()).isEqualTo(404);
    assertThat(api("POST", jobPath + "/replay", other, null, null).statusCode()).isEqualTo(404);
    assertThat(api("POST", jobPath + "/replay", KEY, null, null).statusCode()).isEqualTo(409);
    assertThat(api("GET", "/admin", KEY, null, null).statusCode()).isEqualTo(401);

    var untouched = json(api("GET", endpointPath, KEY, null, null), 200);
    assertThat(untouched.get("enabled").asBoolean()).isFalse();
    assertThat(untouched.get("ratePerSecond").asInt()).isOne();
    assertThat(untouched.has("signingSecret")).isFalse();
    assertThat(json(api("GET", "/deliveries?eventId=" + original, ADMIN, null, null), 200))
        .hasSize(1);
    assertThat(
            json(
                api("GET", "/deliveries?eventId=" + original + "&tenant=other", ADMIN, null, null),
                200))
        .isEmpty();

    assertThat(api("DELETE", endpointPath, KEY, null, null).statusCode()).isEqualTo(204);
    assertThat(awaitDelivery(original, "CANCELLED")).isEqualTo(ownJob);
    assertThat(api("POST", jobPath + "/replay", KEY, null, null).statusCode()).isEqualTo(409);
    assertThat(json(api("GET", jobPath + "/attempts", KEY, null, null), 200)).isEmpty();
  }

  @Test
  void validatesPublishLimits() throws Exception {
    String valid = "{\"eventType\":\"validation\",\"payload\":{}}";
    assertThat(api("POST", "/events", KEY, valid, null).statusCode()).isEqualTo(400);
    assertThat(api("POST", "/events", KEY, valid, "").statusCode()).isEqualTo(400);
    assertThat(api("POST", "/events", KEY, valid, "k".repeat(201)).statusCode()).isEqualTo(400);
    for (String body :
        List.of(
            "{",
            "{\"eventType\":\"validation\"}",
            "{\"eventType\":\" \",\"payload\":{}}",
            "{\"eventType\":\"" + "x".repeat(101) + "\",\"payload\":{}}")) {
      assertThat(api("POST", "/events", KEY, body, "validation-key").statusCode())
          .as("request body %s", body)
          .isEqualTo(400);
    }
    assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'validation-key'"))
        .isZero();

    String maxType = "x".repeat(100);
    var accepted = publish("k".repeat(200), maxType);
    assertThat(accepted.get("eventType").asText()).isEqualTo(maxType);
    assertThat(accepted.get("deliveryCount").asInt()).isZero();
  }

  @Test
  void exportsMetricsAndAttemptIds() throws Exception {
    endpoint("observability?firstStatus=500", "observability", 100, true);
    String event = publish("observability", "observability").get("id").asText();
    String delivery = awaitDelivery(event, "SUCCEEDED");

    String apiMetrics = prometheus("http://localhost:" + managementPort);
    assertThat(apiMetrics).contains("relay_queue_depth");
    String workerManagement = "http://" + worker.getHost() + ":" + worker.getMappedPort(8081);
    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(
            () -> {
              assertThat(prometheus(workerManagement))
                  .contains(
                      "relay_delivery_latency_seconds_bucket",
                      "relay_delivery_attempts_total{outcome=\"SUCCESS\"}",
                      "relay_delivery_attempts_total{outcome=\"HTTP_ERROR\"}",
                      "relay_delivery_retries_total");
              assertThat(
                      worker
                          .getLogs()
                          .lines()
                          .anyMatch(
                              line ->
                                  line.contains("Webhook attempt finished")
                                      && line.contains("\"event_id\":\"" + event + "\"")
                                      && line.contains("\"delivery_id\":\"" + delivery + "\"")))
                  .isTrue();
            });
  }

  private String prometheus(String management) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create(management + "/actuator/prometheus"))
            .timeout(Duration.ofSeconds(5))
            .GET()
            .build();
    var response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).isEqualTo(200);
    return response.body();
  }

  @Test
  void authenticatesBrowserAdmin() throws Exception {
    String encoded = adminUsers.loadUserByUsername("admin").getPassword();
    assertThat(encoded).doesNotContain(ADMIN, "{noop}");
    assertThat(adminPasswordEncoder.matches(ADMIN, encoded)).isTrue();
    for (String key : List.of(KEY, ADMIN)) {
      String basic =
          Base64.getEncoder().encodeToString(("admin:" + key).getBytes(StandardCharsets.UTF_8));
      var request =
          HttpRequest.newBuilder(URI.create(base() + "/admin"))
              .header("Authorization", "Basic " + basic)
              .GET()
              .build();
      assertThat(HTTP.send(request, HttpResponse.BodyHandlers.discarding()).statusCode())
          .isEqualTo(key.equals(ADMIN) ? 200 : 401);
    }
  }

  @Test
  void preservesDecimalPrecision() throws Exception {
    String amount = "12345678901234567890.1234567890123456789";
    String key = "decimal-payload";
    String body = "{\"eventType\":\"payment\",\"payload\":{\"amount\":" + amount + "}}";
    assertThat(api("POST", "/events", KEY, body, key).statusCode()).isEqualTo(202);
    assertThat(
            sql.sql("SELECT payload->>'amount' FROM event WHERE idempotency_key = :key")
                .param("key", key)
                .query(String.class)
                .single())
        .isEqualTo(amount);
  }

  @Test
  void rejectsValuesPostgresCannotStore() throws Exception {
    String key = "invalid-db-value";
    for (String body :
        List.of(
            "{\"eventType\":\"bad\\u0000type\",\"payload\":{}}",
            "{\"eventType\":\"invalid\",\"payload\":{\"name\":\"bad\\u0000name\"}}",
            "{\"eventType\":\"invalid\",\"payload\":1e200000}")) {
      var error = json(api("POST", "/events", KEY, body, key), 400);
      assertThat(error.get("detail").asText())
          .contains(body.contains("bad\\u0000type") ? "eventType" : "payload");
    }
    assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'invalid-db-value'"))
        .isZero();
    publish(key, "valid");
  }

  @Test
  void capsJsonBodyBytes() throws Exception {
    String prefix = "{\"eventType\":\"body-limit\",\"payload\":\"";
    String suffix = "\"}";
    String exact =
        prefix + "é".repeat((1024 * 1024 - prefix.length() - suffix.length()) / 2) + suffix;
    exact += " ".repeat(1024 * 1024 - exact.getBytes(StandardCharsets.UTF_8).length);
    String oversized = exact + " ";
    String key = "body-limit";
    assertThat(api("POST", "/events", KEY, oversized, key).statusCode()).isEqualTo(413);
    var chunked =
        HttpRequest.newBuilder(URI.create(base() + "/events"))
            .header("X-API-Key", KEY)
            .header("Idempotency-Key", key)
            .header("Content-Type", "application/json")
            .POST(
                HttpRequest.BodyPublishers.ofInputStream(
                    () ->
                        new java.io.ByteArrayInputStream(
                            oversized.getBytes(StandardCharsets.UTF_8))))
            .build();
    assertThat(HTTP.send(chunked, HttpResponse.BodyHandlers.discarding()).statusCode())
        .isEqualTo(413);
    assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'body-limit'")).isZero();
    assertThat(api("POST", "/events", KEY, exact, key).statusCode()).isEqualTo(202);
  }

  @Test
  void createsEnabledEndpointWithDefaultRate() throws Exception {
    String body =
        """
        {"url":"http://receiver:8090/hook/defaults","subscriptions":["defaults"]}
        """;
    var created = json(api("POST", "/endpoints", KEY, body, null), 201).get("endpoint");
    assertThat(created.get("enabled").asBoolean()).isTrue();
    assertThat(created.get("ratePerSecond").asInt()).isEqualTo(10);
    String id = created.get("id").asText();
    assertThat(json(api("GET", "/endpoints/" + id, KEY, null, null), 200)).isEqualTo(created);
    awaitDelivery(publish("defaults", "defaults").get("id").asText(), "SUCCEEDED");

    var disabled =
        json(
                api(
                    "POST",
                    "/endpoints",
                    KEY,
                    endpointBody("explicit", "defaults", 3, false),
                    null),
                201)
            .get("endpoint");
    assertThat(disabled.get("enabled").asBoolean()).isFalse();
    assertThat(disabled.get("ratePerSecond").asInt()).isEqualTo(3);
    assertBadRequest("PUT", "/endpoints/" + id, KEY, body, null, "ratePerSecond", "required");
  }

  @Test
  void namesInvalidFields() throws Exception {
    String event = "{\"eventType\":\"validation\",\"payload\":{}}";
    assertBadRequest("POST", "/events", KEY, event, null, "Idempotency-Key", "required");
    assertBadRequest("POST", "/events", KEY, event, "", "Idempotency-Key", "blank");
    assertBadRequest("POST", "/events", KEY, "{\"payload\":{}}", "bad-field", "eventType", "blank");
    assertBadRequest("POST", "/events", KEY, "{", "bad-field", "body", "valid JSON");
    assertBadRequest(
        "POST", "/events", KEY, "{\"eventType\":\"valid\"}", "bad-field", "payload", "null");
    assertBadRequest(
        "POST",
        "/endpoints",
        KEY,
        endpointBody("invalid", "validation", 0, false),
        null,
        "ratePerSecond",
        "greater than or equal to 1");
    assertBadRequest(
        "POST",
        "/endpoints",
        KEY,
        "{\"url\":\"invalid\",\"subscriptions\":[]}",
        null,
        "url",
        "allowed webhook URL");
    assertBadRequest(
        "POST",
        "/endpoints",
        KEY,
        "{\"url\":\"https://example.com\",\"subscriptions\":[],\"ratePerSecond\":\"fast\"}",
        null,
        "ratePerSecond",
        "invalid JSON value");
    assertBadRequest("GET", "/endpoints", ADMIN, null, null, "tenant", "1 to 100");
    assertBadRequest(
        "GET", "/deliveries?limit=0", KEY, null, null, "limit", "greater than or equal to 1");
    assertBadRequest("GET", "/deliveries?state=unknown", KEY, null, null, "state", "invalid value");
    assertBadRequest("GET", "/endpoints/invalid", KEY, null, null, "id", "invalid value");
  }

  private void assertBadRequest(
      String method,
      String path,
      String key,
      String body,
      String idempotency,
      String field,
      String problem)
      throws Exception {
    assertThat(json(api(method, path, key, body, idempotency), 400).path("detail").asText())
        .contains(field, problem);
  }

  @Test
  void checksRateAndPaginationLimits() throws Exception {
    String type = "page-boundaries";
    for (int invalid : List.of(0, 10001)) {
      assertThat(
              api(
                      "POST",
                      "/endpoints",
                      KEY,
                      endpointBody("invalid-rate", type, invalid, false),
                      null)
                  .statusCode())
          .isEqualTo(400);
    }
    String first = endpoint("page-first", type, 1, false);
    String second = endpoint("page-second", type, 10000, false);
    String event = publish("page-boundaries", type).get("id").asText();
    String path = "/deliveries?eventId=" + event + "&state=PENDING";
    var all = json(api("GET", path + "&limit=200&offset=0", KEY, null, null), 200);
    assertThat(all).hasSize(2);
    assertThat(all)
        .extracting(job -> job.get("endpointId").asText())
        .containsExactlyInAnyOrder(first, second);
    for (int offset = 0; offset < 2; offset++) {
      var page = json(api("GET", path + "&limit=1&offset=" + offset, KEY, null, null), 200);
      assertThat(page).containsExactly(all.get(offset));
    }
    assertThat(json(api("GET", path + "&offset=100000", KEY, null, null), 200)).isEmpty();
    for (String invalid :
        List.of("limit=0", "limit=201", "offset=-1", "offset=100001", "state=unknown")) {
      assertThat(api("GET", "/deliveries?" + invalid, KEY, null, null).statusCode())
          .as("query %s", invalid)
          .isEqualTo(400);
    }
  }

  @Test
  void defersDuringRedisFailure() throws Exception {
    String target = "redis-recovery";
    String endpoint = endpoint(target, target, 100, true);
    String redisKey = "relay:rate:" + endpoint;
    // The Lua quota script expects a hash. This faults only this endpoint's real Redis command.
    assertThat(REDIS.execInContainer("redis-cli", "SET", redisKey, "wrong-type").getStdout())
        .isEqualTo("OK\n");
    String event;
    try {
      event = publish("redis-recovery", target).get("id").asText();
      UUID eventId = UUID.fromString(event);
      await()
          .atMost(Duration.ofSeconds(10))
          .untilAsserted(
              () -> {
                assertThat(
                        sql.sql(
                                """
                                SELECT count(*) FROM delivery
                                WHERE event_id = :event AND state = 'PENDING' AND attempts = 0 AND due_at > created_at
                                """)
                            .param("event", eventId)
                            .query(Long.class)
                            .single())
                    .isOne();
                assertThat(stats(target).get("requests").asInt()).isZero();
              });
    } finally {
      assertThat(REDIS.execInContainer("redis-cli", "DEL", redisKey).getStdout()).isEqualTo("1\n");
    }
    String id = awaitDelivery(event, "SUCCEEDED");
    var attempts = json(api("GET", "/deliveries/" + id + "/attempts", KEY, null, null), 200);
    assertThat(attempts)
        .singleElement()
        .satisfies(
            attempt -> {
              assertThat(attempt.get("number").asInt()).isOne();
              assertThat(attempt.get("outcome").asText()).isEqualTo("SUCCESS");
            });
    assertThat(stats(target).get("requests").asInt()).isOne();
  }

  @Test
  void signsUtf8AndReusesIdOnTimeout() throws Exception {
    String type = "wire";
    var created =
        json(
            api(
                "POST",
                "/endpoints",
                KEY,
                endpointBody("wire?capture=1&firstHold=20", type, 100, true),
                null),
            201);
    String secret = created.get("signingSecret").asText();
    var accepted =
        json(
            api(
                "POST",
                "/events",
                KEY,
                """
                {"eventType":"wire","payload":{"text":"café ☕"}}
                """,
                "wire"),
            202);
    String event = accepted.get("id").asText();
    String id = awaitDelivery(event, "SUCCEEDED");

    var stats = stats("wire");
    var captured = stats.get("captured");
    assertThat(captured).hasSize(2);
    assertThat(stats.get("sideEffects").asInt()).isOne();
    assertThat(stats.get("duplicates").asInt()).isOne();
    long firstTimestamp = captured.get(0).get("timestamp").asLong();
    assertThat(captured.get(1).get("timestamp").asLong()).isGreaterThan(firstTimestamp);
    for (int index = 0; index < captured.size(); index++) {
      var request = captured.get(index);
      long arrival = stats.get("arrivals").get(index).asLong();
      assertThat(request.get("timestamp").asLong()).isBetween(arrival - 2, arrival);
      assertThat(request.get("id").asText()).isEqualTo(id);
      byte[] body = Base64.getDecoder().decode(request.get("body").asText());
      var mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
      mac.update(
          (request.get("timestamp").asText() + "." + id + ".").getBytes(StandardCharsets.UTF_8));
      assertThat(request.get("signature").asText())
          .isEqualTo("v1=" + HexFormat.of().formatHex(mac.doFinal(body)));
      var payload = mapper.readTree(body);
      assertThat(payload.get("id").asText()).isEqualTo(event);
      assertThat(payload.get("tenant").asText()).isEqualTo("demo");
      assertThat(payload.get("payload").get("text").asText()).isEqualTo("café ☕");
    }
    var attempts = json(api("GET", "/deliveries/" + id + "/attempts", KEY, null, null), 200);
    assertThat(attempts).hasSize(2);
    assertThat(attempts.get(0).get("responseCode").isNull()).isTrue();
    assertThat(attempts.get(0).get("retryAt").isTextual()).isTrue();
    assertThat(attempts.get(1).get("outcome").asText()).isEqualTo("SUCCESS");
  }

  @Test
  void rejectsExcessReceiverHeaders() throws Exception {
    endpoint("many-headers?headers=64", "many-headers", 100, true);
    String event = publish("many-headers", "many-headers").get("id").asText();
    String delivery = awaitDelivery(event, "DEAD");
    var attempts = json(api("GET", "/deliveries/" + delivery + "/attempts", KEY, null, null), 200);
    assertThat(attempts).hasSize(3);
    assertThat(attempts)
        .allSatisfy(
            attempt -> {
              assertThat(attempt.get("outcome").asText()).isEqualTo("IO_ERROR");
              assertThat(attempt.get("responseCode").isNull()).isTrue();
            });
    endpoint("normal-headers", "normal-headers", 100, true);
    awaitDelivery(publish("normal-headers", "normal-headers").get("id").asText(), "SUCCEEDED");
  }

  @Test
  void retriesWithoutFollowingRedirects() throws Exception {
    endpoint("redirect?status=307&redirect=1", "redirect", 100, true);
    String event = publish("redirect", "redirect").get("id").asText();
    String id = awaitDelivery(event, "DEAD");
    var attempts = json(api("GET", "/deliveries/" + id + "/attempts", KEY, null, null), 200);
    assertThat(attempts)
        .hasSize(3)
        .allSatisfy(
            attempt -> {
              assertThat(attempt.get("responseCode").asInt()).isEqualTo(307);
              assertThat(attempt.get("outcome").asText()).isEqualTo("HTTP_ERROR");
            });
    assertThat(stats("redirect").get("requests").asInt()).isEqualTo(3);
    assertThat(stats("redirect-destination").get("requests").asInt()).isZero();
  }

  @Test
  @Order(100)
  void blocksKafkaPartitionOnMalformedRecord() throws Exception {
    try (var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
        var producer =
            new KafkaProducer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers()),
                new StringSerializer(),
                new StringSerializer())) {
      ensureTopic(admin);
      var before =
          producer
              .send(new ProducerRecord<>(TOPIC, 0, null, kafkaEvent("before-poison")))
              .get(10, TimeUnit.SECONDS);
      var partition = new TopicPartition(TOPIC, before.partition());
      await()
          .atMost(Duration.ofSeconds(20))
          .untilAsserted(
              () -> assertThat(committedOffset(admin, partition)).isEqualTo(before.offset() + 1));

      var poison =
          producer
              .send(new ProducerRecord<>(TOPIC, 0, null, kafkaEvent("poison") + " {}"))
              .get(10, TimeUnit.SECONDS);
      var after =
          producer
              .send(new ProducerRecord<>(TOPIC, 0, null, kafkaEvent("after-poison")))
              .get(10, TimeUnit.SECONDS);
      await()
          .during(Duration.ofSeconds(3))
          .atMost(Duration.ofSeconds(10))
          .untilAsserted(
              () -> {
                assertThat(committedOffset(admin, partition)).isEqualTo(poison.offset());
                assertThat(
                        count(
                            "SELECT count(*) FROM event WHERE idempotency_key IN ('poison',"
                                + " 'after-poison')"))
                    .isZero();
              });

      var listener = listeners.getListenerContainers().iterator().next();
      listener.stop();
      try {
        admin
            .alterConsumerGroupOffsets(
                GROUP, Map.of(partition, new OffsetAndMetadata(after.offset())))
            .all()
            .get(10, TimeUnit.SECONDS);
      } finally {
        listener.start();
      }
      await()
          .atMost(Duration.ofSeconds(20))
          .untilAsserted(
              () -> assertThat(committedOffset(admin, partition)).isEqualTo(after.offset() + 1));
      assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'after-poison'"))
          .isOne();
      assertThat(count("SELECT count(*) FROM event WHERE idempotency_key = 'poison'")).isZero();
    }
  }

  private void ensureTopic(Admin admin) throws Exception {
    if (!admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(TOPIC)) {
      admin
          .createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1)))
          .all()
          .get(10, TimeUnit.SECONDS);
    }
  }

  private String kafkaEvent(String key) {
    return """
    {"tenant":"demo","idempotencyKey":"%s","eventType":"kafka-validation","payload":{}}
    """
        .formatted(key);
  }

  private long committedOffset(Admin admin, TopicPartition partition) throws Exception {
    var offset =
        admin
            .listConsumerGroupOffsets(GROUP)
            .partitionsToOffsetAndMetadata()
            .get(5, TimeUnit.SECONDS)
            .get(partition);
    return offset == null ? -1 : offset.offset();
  }

  private static GenericContainer<?> newWorker() {
    return new GenericContainer<>("eclipse-temurin:21-jre")
        .withNetwork(NETWORK)
        .withExposedPorts(8081)
        .withCopyFileToContainer(
            MountableFile.forHostPath(Path.of("target/relay.jar")), "/relay.jar")
        .withEnv(
            Map.ofEntries(
                Map.entry("DB_URL", "jdbc:postgresql://postgres:5432/relay"),
                Map.entry("DB_USER", "relay"),
                Map.entry("DB_PASSWORD", "integration-db"),
                Map.entry("REDIS_URL", "redis://redis:6379"),
                Map.entry("RELAY_ALLOW_PRIVATE_HTTP", "true"),
                Map.entry("RELAY_API_ENABLED", "false"),
                Map.entry("RELAY_WORKERS", "4"),
                Map.entry("RELAY_TIMEOUT", "10s"),
                Map.entry("RELAY_LEASE", "12s"),
                Map.entry("RELAY_INITIAL_BACKOFF", "400ms"),
                Map.entry("RELAY_MAX_ATTEMPTS", "3"),
                Map.entry("RELAY_DISABLE_AFTER", "4"),
                Map.entry("RELAY_POLL_MS", "45")))
        .withCommand("java", "-jar", "/relay.jar")
        .waitingFor(
            Wait.forHttp("/actuator/health/readiness")
                .forPort(8081)
                .withStartupTimeout(Duration.ofSeconds(90)));
  }

  private String awaitDelivery(String event, String state) throws Exception {
    String path = "/deliveries?eventId=" + event + "&state=" + state;
    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () -> assertThat(json(api("GET", path, KEY, null, null), 200).size()).isEqualTo(1));
    return json(api("GET", path, KEY, null, null), 200).get(0).get("id").asText();
  }

  private JsonNode stats(String name) throws Exception {
    String url =
        "http://" + RECEIVER.getHost() + ":" + RECEIVER.getMappedPort(8090) + "/stats/" + name;
    return json(
        HTTP.send(
            HttpRequest.newBuilder(URI.create(url)).GET().build(),
            HttpResponse.BodyHandlers.ofString()),
        200);
  }

  private String endpoint(String target, String type, int rate, boolean enabled) throws Exception {
    var endpoint =
        json(api("POST", "/endpoints", KEY, endpointBody(target, type, rate, enabled), null), 201);
    assertThat(endpoint.get("signingSecret").asText()).hasSize(43);
    return endpoint.get("endpoint").get("id").asText();
  }

  private String endpointBody(String target, String type, int rate, boolean enabled) {
    return """
    {"url":"http://receiver:8090/hook/%s","enabled":%s,"ratePerSecond":%d,"subscriptions":["%s"]}
    """
        .formatted(target, enabled, rate, type);
  }

  private JsonNode publish(String key, String type) throws Exception {
    return json(
        api(
            "POST",
            "/events",
            KEY,
            """
            {"eventType":"%s","payload":{"test":true}}
            """
                .formatted(type),
            key),
        202);
  }

  private long count(String query) {
    return sql.sql(query).query(Long.class).single();
  }

  private HttpResponse<String> api(
      String method, String path, String key, String body, String idempotency) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create(base() + path))
            .timeout(Duration.ofSeconds(20))
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body));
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
