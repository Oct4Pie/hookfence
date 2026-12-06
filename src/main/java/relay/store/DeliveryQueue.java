package relay.store;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class DeliveryQueue {
  private final JdbcClient sql;

  public DeliveryQueue(JdbcClient sql) {
    this.sql = sql;
  }

  public record Job(
      UUID id,
      UUID eventId,
      UUID endpointId,
      UUID token,
      int attempts,
      long endpointVersion,
      String url,
      String secret,
      int rate,
      String body) {}

  public record Outcome(Integer responseCode, String name) {
    public boolean success() {
      return responseCode != null && responseCode >= 200 && responseCode < 300;
    }
  }

  @Transactional
  public Optional<Job> claim(Duration lease, int maxAttempts) {
    UUID token = UUID.randomUUID();
    Optional<Job> candidate =
        sql.sql(
                """
                SELECT d.id, d.event_id, d.endpoint_id, d.attempts, e.version, e.url, e.secret, e.rate_per_second,
                       jsonb_build_object('id', v.id, 'tenant', v.tenant, 'type', v.event_type,
                                          'payload', v.payload, 'createdAt', v.created_at)::text AS body
                FROM delivery d JOIN endpoint e ON d.endpoint_id = e.id JOIN event v ON v.id = d.event_id
                WHERE e.enabled AND NOT e.deleted AND d.attempts < :max
                  AND ((d.state = 'PENDING' AND d.due_at <= statement_timestamp())
                    OR (d.state = 'LEASED' AND d.lease_until <= statement_timestamp()))
                ORDER BY CASE WHEN d.state = 'LEASED' THEN d.lease_until ELSE d.due_at END, d.id
                LIMIT 1 FOR UPDATE OF d SKIP LOCKED
                """)
            .param("max", maxAttempts)
            .query((rs, row) -> job(rs, token))
            .optional();
    candidate.ifPresent(
        job -> {
          sql.sql(
                  """
                  UPDATE attempt SET finished_at = clock_timestamp(), outcome = 'LEASE_EXPIRED'
                  WHERE delivery_id = :id AND finished_at IS NULL
                  """)
              .param("id", job.id())
              .update();
          sql.sql(
                  """
                  UPDATE delivery SET state = 'LEASED', attempts = :number, lease_token = :token,
                      lease_until = clock_timestamp() + :millis * interval '1 millisecond'
                  WHERE id = :id
                  """)
              .param("id", job.id())
              .param("number", job.attempts())
              .param("token", token)
              .param("millis", lease.toMillis())
              .update();
          sql.sql("INSERT INTO attempt(delivery_id, number) VALUES (:id, :number)")
              .param("id", job.id())
              .param("number", job.attempts())
              .update();
        });
    return candidate;
  }

  @Transactional
  public boolean defer(Job job, Duration delay) {
    if (transition(job, "PENDING", delay, -1).isEmpty()) {
      return false;
    }
    sql.sql("DELETE FROM attempt WHERE delivery_id = :id AND number = :number")
        .param("id", job.id())
        .param("number", job.attempts())
        .update();
    return true;
  }

  @Transactional
  public Optional<OffsetDateTime> finish(
      Job job, Outcome outcome, Duration delay, int maxAttempts, int disableAfter) {
    String state =
        outcome.success() ? "SUCCEEDED" : job.attempts() >= maxAttempts ? "DEAD" : "PENDING";
    var nextDue = transition(job, state, delay, 0);
    if (nextDue.isEmpty()) {
      return Optional.empty();
    }
    OffsetDateTime dueAt = nextDue.orElseThrow();
    sql.sql(
            """
            UPDATE attempt SET finished_at = :finished, response_code = :code, outcome = :outcome, retry_at = :retry
            WHERE delivery_id = :id AND number = :number
            """)
        .param("id", job.id())
        .param("number", job.attempts())
        .param("code", outcome.responseCode())
        .param("outcome", outcome.name())
        .param("finished", dueAt.minus(delay))
        .param("retry", "PENDING".equals(state) ? dueAt : null)
        .update();
    sql.sql(
            """
            UPDATE endpoint SET
                consecutive_failures = CASE WHEN :success THEN 0 ELSE consecutive_failures + 1 END,
                enabled = :success OR consecutive_failures + 1 < :threshold,
                version = CASE WHEN NOT :success AND consecutive_failures + 1 >= :threshold
                               THEN version + 1 ELSE version END
            WHERE id = :id AND version = :version AND enabled AND NOT deleted
            """)
        .param("success", outcome.success())
        .param("threshold", disableAfter)
        .param("id", job.endpointId())
        .param("version", job.endpointVersion())
        .update();
    return sql.sql("SELECT created_at FROM delivery WHERE id = :id")
        .param("id", job.id())
        .query((rs, row) -> rs.getObject(1, OffsetDateTime.class))
        .optional();
  }

  @Transactional
  public void sweep(int maxAttempts) {
    sql.sql(
            """
            WITH stale AS (
                SELECT d.id, CASE WHEN e.deleted THEN 'CANCELLED' ELSE 'DEAD' END AS next_state
                FROM delivery d JOIN endpoint e ON d.endpoint_id = e.id
                WHERE (d.state = 'PENDING' OR
                       (d.state = 'LEASED' AND d.lease_until <= statement_timestamp()))
                      AND (e.deleted OR d.attempts >= :max)
                ORDER BY d.due_at, d.id
                LIMIT 200 FOR UPDATE OF d SKIP LOCKED
            ), completed AS (
                UPDATE delivery d SET state = stale.next_state, completed_at = clock_timestamp(),
                    lease_token = NULL, lease_until = NULL
                FROM stale WHERE d.id = stale.id RETURNING d.id
            )
            UPDATE attempt a SET finished_at = clock_timestamp(), outcome = 'LEASE_EXPIRED'
            FROM completed c WHERE a.delivery_id = c.id AND a.finished_at IS NULL
            """)
        .param("max", maxAttempts)
        .update();
  }

  public boolean canSend(Job job, Duration timeout) {
    return sql.sql(
            """
            SELECT EXISTS (
                SELECT 1 FROM delivery
                WHERE id = :id AND lease_token = :token
                  AND lease_until > clock_timestamp() + :millis * interval '1 millisecond'
            )
            """)
        .param("id", job.id())
        .param("token", job.token())
        .param("millis", timeout.toMillis())
        .query(Boolean.class)
        .single();
  }

  public long depth(int maxAttempts) {
    return sql.sql(
            """
            SELECT count(*) FROM delivery d JOIN endpoint e ON e.id = d.endpoint_id
            WHERE e.enabled AND NOT e.deleted AND d.attempts < :max
              AND ((d.state = 'PENDING' AND d.due_at <= statement_timestamp())
                OR (d.state = 'LEASED' AND d.lease_until <= statement_timestamp()))
            """)
        .param("max", maxAttempts)
        .query(Long.class)
        .single();
  }

  private Optional<OffsetDateTime> transition(
      Job job, String state, Duration delay, int attemptDelta) {
    return sql.sql(
            """
            UPDATE delivery SET state = :state, lease_token = NULL, lease_until = NULL,
                attempts = attempts + :delta,
                due_at = clock_timestamp() + :millis * interval '1 millisecond',
                completed_at = CASE WHEN :state = 'PENDING' THEN NULL ELSE clock_timestamp() END
            WHERE id = :id AND lease_token = :token AND lease_until > clock_timestamp() RETURNING due_at
            """)
        .param("state", state)
        .param("millis", delay.toMillis())
        .param("delta", attemptDelta)
        .param("id", job.id())
        .param("token", job.token())
        .query((rs, row) -> rs.getObject(1, OffsetDateTime.class))
        .optional();
  }

  private static Job job(ResultSet rs, UUID token) throws SQLException {
    return new Job(
        rs.getObject("id", UUID.class),
        rs.getObject("event_id", UUID.class),
        rs.getObject("endpoint_id", UUID.class),
        token,
        rs.getInt("attempts") + 1,
        rs.getLong("version"),
        rs.getString("url"),
        rs.getString("secret"),
        rs.getInt("rate_per_second"),
        rs.getString("body"));
  }
}
