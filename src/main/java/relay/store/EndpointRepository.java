package relay.store;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

interface EndpointRepository extends JpaRepository<Endpoint, UUID> {
    List<Endpoint> findByTenantAndDeletedFalseOrderById(String tenant);
    Optional<Endpoint> findByIdAndTenantAndDeletedFalse(UUID id, String tenant);
}
