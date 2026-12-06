package relay.store;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class Deliveries {
  private static final String VIEW =
      """
      SELECT d.id, d.event_id, d.endpoint_id, d.replay_of, e.tenant, e.url, d.state, d.attempts,
             d.created_at, d.due_at, d.completed_at
      FROM delivery d JOIN endpoint e ON d.endpoint_id = e.id
      """;
  private final JdbcClient sql;

  public Deliveries(JdbcClient sql) {
    this.sql = sql;
  }

  public enum State {
    PENDING,
    LEASED,
    SUCCEEDED,
    DEAD,
    CANCELLED
  }

  public record View(
      UUID id,
      UUID eventId,
      UUID endpointId,
      UUID replayOf,
      String tenant,
      String url,
      State state,
      int attempts,
      OffsetDateTime createdAt,
      OffsetDateTime dueAt,
      OffsetDateTime completedAt) {}

  public record Attempt(
      int number,
      Integer responseCode,
      String outcome,
      OffsetDateTime startedAt,
      OffsetDateTime finishedAt,
      OffsetDateTime retryAt) {}

  public List<View> list(
      String tenant, State state, UUID endpointId, UUID eventId, int limit, int offset) {
    return sql.sql(
            VIEW
                + """
                WHERE (CAST(:tenant AS text) IS NULL OR e.tenant = :tenant)
                  AND (CAST(:state AS text) IS NULL OR d.state = :state)
                  AND (CAST(:endpoint AS uuid) IS NULL OR d.endpoint_id = :endpoint)
                  AND (CAST(:event AS uuid) IS NULL OR d.event_id = :event)
                ORDER BY d.created_at DESC, d.id DESC LIMIT :limit OFFSET :offset
                """)
        .param("tenant", tenant)
        .param("state", state == null ? null : state.name())
        .param("endpoint", endpointId)
        .param("event", eventId)
        .param("limit", limit)
        .param("offset", offset)
        .query(View.class)
        .list();
  }

  public View get(String tenant, UUID id) {
    return sql.sql(
            VIEW + " WHERE d.id = :id AND (CAST(:tenant AS text) IS NULL OR e.tenant = :tenant)")
        .param("id", id)
        .param("tenant", tenant)
        .query(View.class)
        .optional()
        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
  }

  public List<Attempt> attempts(String tenant, UUID id) {
    get(tenant, id);
    return sql.sql(
            """
            SELECT number, response_code, outcome, started_at, finished_at, retry_at
            FROM attempt WHERE delivery_id = :id ORDER BY number
            """)
        .param("id", id)
        .query(Attempt.class)
        .list();
  }

  @Transactional
  public View replay(String tenant, UUID originalId) {
    View original = get(tenant, originalId);
    if (original.state() == State.PENDING || original.state() == State.LEASED) {
      throw new ResponseStatusException(
          HttpStatus.CONFLICT, "Only terminal deliveries can be replayed");
    }
    UUID id = UUID.randomUUID();
    int inserted =
        sql.sql(
                """
                INSERT INTO delivery(id, event_id, endpoint_id, replay_of)
                SELECT :id, :event, e.id, :original FROM endpoint e WHERE e.id = :endpoint AND NOT e.deleted
                FOR SHARE OF e
                """)
            .param("id", id)
            .param("event", original.eventId())
            .param("original", original.id())
            .param("endpoint", original.endpointId())
            .update();
    if (inserted == 0) {
      throw new ResponseStatusException(HttpStatus.CONFLICT, "Endpoint was deleted");
    }
    return get(tenant, id);
  }
}
