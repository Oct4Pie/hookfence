package relay;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import relay.store.Deliveries;
import relay.store.DeliveryQueue;
import relay.store.DeliveryQueue.Job;
import relay.store.DeliveryQueue.Outcome;
import relay.store.Endpoints;
import relay.store.Events;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "management.server.port=0", "relay.workers=0", "relay.api-enabled=false", "relay.kafka-enabled=false"
})
class DeliveryQueueIT {
    private static final String TENANT = "queue-test";
    private static final String URL = "https://example.com/first";
    private static final Duration LEASE = Duration.ofMinutes(1);
    private static final Outcome SUCCESS = new Outcome(204, "SUCCESS");
    private static final Outcome FAILURE = new Outcome(503, "HTTP_ERROR");

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    JdbcClient sql;
    @Autowired
    TransactionTemplate transaction;
    @Autowired
    DeliveryQueue queue;
    @Autowired
    Endpoints endpoints;
    @Autowired
    Events events;
    @Autowired
    Deliveries deliveries;

    @BeforeEach
    void clearQueue() {
        sql.sql("TRUNCATE attempt, delivery, event, subscription, endpoint").update();
    }

    @Test
    void concurrentClaimSkipsLockedOldestRowAndReservesEachJobOnce() throws Exception {
        createEndpoint("claim", true);
        UUID oldest = enqueue("first", "claim");
        UUID next = enqueue("second", "claim");
        sql.sql("UPDATE delivery SET due_at = due_at - interval '1 minute' WHERE id = :id")
                .param("id", oldest).update();

        // Hold the first claim open while a different connection attempts its own claim.
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            transaction.executeWithoutResult(status -> {
                assertThat(claim(3).id()).isEqualTo(oldest);
                var competing = workers.submit(() -> claim(3));
                try {
                    Job second = competing.get(5, TimeUnit.SECONDS);
                    assertThat(second.id()).isEqualTo(next);
                    assertThat(second.attempts()).isOne();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                } catch (ExecutionException | TimeoutException e) {
                    throw new AssertionError("The competing claim must finish while the oldest row is locked", e);
                }
            });
        }

        assertThat(queue.claim(LEASE, 3)).isEmpty();
        assertThat(deliveries.attempts(TENANT, oldest)).extracting(Deliveries.Attempt::number).containsExactly(1);
        assertThat(deliveries.attempts(TENANT, next)).extracting(Deliveries.Attempt::number).containsExactly(1);
    }

    @Test
    void expiredAndReplacedLeaseCannotSendDeferOrFinish() {
        UUID endpoint = createEndpoint("fencing", true);
        UUID id = enqueue("fencing", "fencing");
        Job stale = claim(3);
        assertThat(queue.canSend(stale, Duration.ofSeconds(1))).isTrue();
        assertThat(queue.canSend(stale, LEASE)).isFalse();
        expire(id);

        assertThat(queue.canSend(stale, Duration.ZERO)).isFalse();
        assertThat(queue.finish(stale, FAILURE, Duration.ZERO, 3, 1)).isEmpty();
        assertThat(queue.defer(stale, Duration.ZERO)).isFalse();

        Job replacement = claim(3);
        assertThat(replacement.id()).isEqualTo(stale.id());
        assertThat(replacement.token()).isNotEqualTo(stale.token());
        assertThat(queue.canSend(stale, Duration.ZERO)).isFalse();
        assertThat(queue.canSend(replacement, Duration.ofSeconds(1))).isTrue();
        assertThat(queue.defer(stale, Duration.ZERO)).isFalse();
        assertThat(queue.finish(stale, FAILURE, Duration.ZERO, 3, 1)).isEmpty();
        assertThat(deliveries.get(TENANT, id).state()).isEqualTo(Deliveries.State.LEASED);
        assertThat(queue.finish(replacement, SUCCESS, Duration.ZERO, 3, 1)).isPresent();
        assertThat(queue.finish(replacement, FAILURE, Duration.ZERO, 3, 1)).isEmpty();

        assertThat(endpoints.get(TENANT, endpoint).enabled()).isTrue();
        assertThat(deliveries.get(TENANT, id).state()).isEqualTo(Deliveries.State.SUCCEEDED);
        var attempts = deliveries.attempts(TENANT, id);
        assertThat(attempts).extracting(Deliveries.Attempt::outcome).containsExactly("LEASE_EXPIRED", "SUCCESS");
        assertThat(attempts.getFirst().responseCode()).isNull();
        assertThat(attempts.getLast().responseCode()).isEqualTo(204);
    }

    @Test
    void sweeperLeavesLiveLeaseAloneThenDeadLettersExpiredFinalAttempt() {
        createEndpoint("final-attempt", true);
        UUID id = enqueue("final-attempt", "final-attempt");
        claim(1);
        queue.sweep(1);
        assertThat(deliveries.get(TENANT, id).state()).isEqualTo(Deliveries.State.LEASED);

        expire(id);
        assertThat(queue.claim(LEASE, 1)).isEmpty();
        queue.sweep(1);
        var dead = deliveries.get(TENANT, id);
        assertThat(dead.state()).isEqualTo(Deliveries.State.DEAD);
        assertThat(dead.attempts()).isOne();
        assertThat(dead.completedAt()).isNotNull();
        assertThat(deliveries.attempts(TENANT, id)).singleElement().satisfies(attempt -> {
            assertThat(attempt.outcome()).isEqualTo("LEASE_EXPIRED");
            assertThat(attempt.finishedAt()).isNotNull();
            assertThat(attempt.retryAt()).isNull();
        });
        queue.sweep(1);
        assertThat(deliveries.get(TENANT, id)).isEqualTo(dead);
    }

    @Test
    void oldEndpointConfigurationCannotDisableAnEditedEndpoint() {
        UUID endpoint = createEndpoint("version", true);
        UUID id = enqueue("version", "version");
        Job old = claim(3);

        String newUrl = "https://example.com/updated";
        endpoints.update(TENANT, endpoint, newUrl, true, 2, Set.of("version"));
        assertThat(queue.finish(old, FAILURE, Duration.ZERO, 3, 1)).isPresent();
        assertThat(deliveries.attempts(TENANT, id)).extracting(Deliveries.Attempt::outcome).containsExactly("HTTP_ERROR");
        assertThat(endpoints.get(TENANT, endpoint).enabled()).isTrue();

        Job retry = claim(3);
        assertThat(retry.id()).isEqualTo(id);
        assertThat(retry.url()).isEqualTo(newUrl);
        assertThat(retry.rate()).isEqualTo(2);
        assertThat(queue.finish(retry, FAILURE, Duration.ZERO, 3, 1)).isPresent();
        assertThat(endpoints.get(TENANT, endpoint).enabled()).isFalse();
    }

    @Test
    void successClearsFailureStreakBeforeLaterFailuresCanDisableEndpoint() {
        UUID endpoint = createEndpoint("failure-streak", true);
        var outcomes = new Outcome[]{FAILURE, SUCCESS, FAILURE};
        for (int index = 0; index < outcomes.length; index++) {
            enqueue("streak-" + index, "failure-streak");
            assertThat(queue.finish(claim(1), outcomes[index], Duration.ZERO, 1, 2)).isPresent();
            assertThat(endpoints.get(TENANT, endpoint).enabled()).isTrue();
        }
        enqueue("consecutive-failure", "failure-streak");
        assertThat(queue.finish(claim(1), FAILURE, Duration.ZERO, 1, 2)).isPresent();
        assertThat(endpoints.get(TENANT, endpoint).enabled()).isFalse();
    }

    @Test
    void queueDepthCountsOnlyWorkEligibleForClaim() {
        createEndpoint("ready", true);
        createEndpoint("parked", false);
        UUID expired = enqueue("expired", "ready");
        claim(3);
        UUID live = enqueue("live", "ready");
        assertThat(claim(3).id()).isEqualTo(live);
        UUID future = enqueue("future", "ready");
        sql.sql("UPDATE delivery SET due_at = clock_timestamp() + interval '1 hour' WHERE id = :id")
                .param("id", future).update();
        enqueue("due", "ready");
        enqueue("parked", "parked");
        expire(expired);
        assertThat(queue.depth(3)).isEqualTo(2);
        assertThat(queue.depth(1)).isOne();
    }

    private UUID createEndpoint(String type, boolean enabled) {
        return endpoints.create(TENANT, URL, enabled, 1, Set.of(type)).endpoint().id();
    }

    private UUID enqueue(String key, String type) {
        var event = events.accept(TENANT, key, type, JsonNodeFactory.instance.objectNode());
        return deliveries.list(TENANT, null, null, event.id(), 1, 0).getFirst().id();
    }

    private Job claim(int maxAttempts) {
        return queue.claim(LEASE, maxAttempts).orElseThrow();
    }

    private void expire(UUID id) {
        sql.sql("UPDATE delivery SET lease_until = clock_timestamp() - interval '1 second' WHERE id = :id")
                .param("id", id).update();
    }
}
