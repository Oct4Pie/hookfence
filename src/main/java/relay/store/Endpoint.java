package relay.store;

import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.Version;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

@Entity
public class Endpoint {
    @Id
    UUID id;
    @Column(length = 100)
    String tenant;
    @Column(length = 2048)
    String url;
    @Column(length = 120)
    String secret;
    boolean enabled;
    int ratePerSecond;
    boolean deleted;
    @Version
    Long version;
    @ElementCollection
    @CollectionTable(name = "subscription", joinColumns = @JoinColumn(name = "endpoint_id"))
    @Column(name = "event_type", length = 100)
    Set<String> subscriptions = new HashSet<>();

    protected Endpoint() {}
}
