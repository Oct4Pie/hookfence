package relay.store;

import java.security.SecureRandom;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class Endpoints {
    private final EndpointRepository repository;
    private final JdbcClient sql;
    private final SecureRandom random = new SecureRandom();

    public Endpoints(EndpointRepository repository, JdbcClient sql) {
        this.repository = repository;
        this.sql = sql;
    }

    public record View(UUID id, String url, boolean enabled, int ratePerSecond, Set<String> subscriptions) {}
    public record Created(View endpoint, String signingSecret) {}

    @Transactional
    public Created create(String tenant, String url, boolean enabled, int rate, Set<String> subscriptions) {
        Endpoint endpoint = new Endpoint();
        endpoint.id = UUID.randomUUID();
        endpoint.tenant = tenant;
        byte[] secret = new byte[32];
        random.nextBytes(secret);
        endpoint.secret = Base64.getUrlEncoder().withoutPadding().encodeToString(secret);
        change(endpoint, url, enabled, rate, subscriptions);
        repository.save(endpoint);
        return new Created(view(endpoint), endpoint.secret);
    }

    @Transactional(readOnly = true)
    public List<View> list(String tenant) {
        return repository.findByTenantAndDeletedFalseOrderById(tenant).stream().map(Endpoints::view).toList();
    }

    @Transactional(readOnly = true)
    public View get(String tenant, UUID id) {
        return view(find(tenant, id));
    }

    @Transactional
    public View update(String tenant, UUID id, String url, boolean enabled, int rate, Set<String> subscriptions) {
        Endpoint endpoint = find(tenant, id);
        change(endpoint, url, enabled, rate, subscriptions);
        repository.flush();
        if (enabled) {
            sql.sql("UPDATE endpoint SET consecutive_failures = 0 WHERE id = :id").param("id", id).update();
        }
        return view(endpoint);
    }

    @Transactional
    public void delete(String tenant, UUID id) {
        Endpoint endpoint = find(tenant, id);
        endpoint.deleted = true;
        endpoint.enabled = false;
        repository.flush();
        // Claim and finalization lock a delivery before an endpoint. Only pending rows are
        // cancelled here, after commit by the worker sweeper, to avoid reversing that lock order.
    }

    private Endpoint find(String tenant, UUID id) {
        return repository.findByIdAndTenantAndDeletedFalse(id, tenant)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    private static void change(Endpoint endpoint, String url, boolean enabled, int rate, Set<String> subscriptions) {
        endpoint.url = url;
        endpoint.enabled = enabled;
        endpoint.ratePerSecond = rate;
        endpoint.subscriptions.clear();
        endpoint.subscriptions.addAll(subscriptions);
    }

    private static View view(Endpoint endpoint) {
        return new View(endpoint.id, endpoint.url, endpoint.enabled, endpoint.ratePerSecond, Set.copyOf(endpoint.subscriptions));
    }
}
