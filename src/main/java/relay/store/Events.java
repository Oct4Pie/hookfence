package relay.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.OffsetDateTime;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class Events {
  private final JdbcClient sql;

  public Events(JdbcClient sql) {
    this.sql = sql;
  }

  public record Accepted(
      UUID id, String tenant, String eventType, OffsetDateTime createdAt, long deliveryCount) {}

  @Transactional
  public Accepted accept(String tenant, String key, String type, JsonNode payload) {
    UUID id = UUID.randomUUID();
    int inserted =
        sql.sql(
                """
                INSERT INTO event(id, tenant, idempotency_key, event_type, payload)
                VALUES (:id, :tenant, :key, :type, CAST(:payload AS jsonb))
                ON CONFLICT (tenant, idempotency_key) DO NOTHING
                """)
            .param("id", id)
            .param("tenant", tenant)
            .param("key", key)
            .param("type", type)
            .param("payload", payload.toString())
            .update();
    if (inserted == 1) {
      sql.sql(
              """
              INSERT INTO delivery(id, event_id, endpoint_id)
              SELECT gen_random_uuid(), :id, e.id
              FROM endpoint e JOIN subscription s ON s.endpoint_id = e.id
              WHERE e.tenant = :tenant AND s.event_type = :type AND NOT e.deleted
              FOR SHARE OF e
              """)
          .param("id", id)
          .param("tenant", tenant)
          .param("type", type)
          .update();
    }
    // A separate READ COMMITTED statement sees the winning insert after any conflict wait.
    return sql.sql(
            """
            SELECT e.id, e.tenant, e.event_type, e.created_at,
                   (SELECT count(*) FROM delivery d WHERE d.event_id = e.id AND d.replay_of IS NULL)
                       AS delivery_count
            FROM event e WHERE e.tenant = :tenant AND e.idempotency_key = :key
            """)
        .param("tenant", tenant)
        .param("key", key)
        .query(Accepted.class)
        .single();
  }
}
