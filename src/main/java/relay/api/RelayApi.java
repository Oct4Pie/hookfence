package relay.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import relay.api.Security.Principal;
import relay.delivery.TargetPolicy;
import relay.store.Deliveries;
import relay.store.Endpoints;
import relay.store.Events;

@RestController
@SecurityRequirement(name = "apiKey")
@ConditionalOnProperty(name = "relay.api-enabled", havingValue = "true")
public class RelayApi {
    private final Events events;
    private final Endpoints endpoints;
    private final Deliveries deliveries;
    private final TargetPolicy targets;

    public RelayApi(Events events, Endpoints endpoints, Deliveries deliveries, TargetPolicy targets) {
        this.events = events;
        this.endpoints = endpoints;
        this.deliveries = deliveries;
        this.targets = targets;
    }

    public record EventInput(@Size(max = 100) String tenant, @NotBlank @Size(max = 100) String eventType,
                             @NotNull JsonNode payload) {}
    public record EndpointInput(@NotBlank @Size(max = 2048) String url, boolean enabled,
                                @Min(1) @Max(10000) int ratePerSecond,
                                @NotNull @Size(max = 100) Set<@NotBlank @Size(max = 100) String> subscriptions) {}

    @PostMapping("/events")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Events.Accepted publish(@Parameter(hidden = true) @AuthenticationPrincipal Principal principal,
                                   @RequestHeader("Idempotency-Key") @NotBlank @Size(max = 200) String key,
                                   @Valid @RequestBody EventInput input) {
        return events.accept(tenant(principal, input.tenant(), false), key, input.eventType(), input.payload());
    }

    @PostMapping("/endpoints")
    @ResponseStatus(HttpStatus.CREATED)
    public Endpoints.Created create(@Parameter(hidden = true) @AuthenticationPrincipal Principal principal,
                                    @RequestParam(required = false) String tenant,
                                    @Valid @RequestBody EndpointInput input) {
        validateUrl(input.url());
        return endpoints.create(tenant(principal, tenant, false), input.url(), input.enabled(),
                input.ratePerSecond(), input.subscriptions());
    }

    @GetMapping("/endpoints")
    public List<Endpoints.View> endpoints(@Parameter(hidden = true) @AuthenticationPrincipal Principal principal,
                                          @RequestParam(required = false) String tenant) {
        return endpoints.list(tenant(principal, tenant, false));
    }

    @GetMapping("/endpoints/{id}")
    public Endpoints.View endpoint(@Parameter(hidden = true) @AuthenticationPrincipal Principal principal,
                                    @RequestParam(required = false) String tenant, @PathVariable UUID id) {
        return endpoints.get(tenant(principal, tenant, false), id);
    }

    @PutMapping("/endpoints/{id}")
    public Endpoints.View update(@Parameter(hidden = true) @AuthenticationPrincipal Principal principal,
                                 @RequestParam(required = false) String tenant, @PathVariable UUID id,
                                 @Valid @RequestBody EndpointInput input) {
        validateUrl(input.url());
        return endpoints.update(tenant(principal, tenant, false), id, input.url(), input.enabled(),
                input.ratePerSecond(), input.subscriptions());
    }

    @DeleteMapping("/endpoints/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@Parameter(hidden = true) @AuthenticationPrincipal Principal principal,
                       @RequestParam(required = false) String tenant, @PathVariable UUID id) {
        endpoints.delete(tenant(principal, tenant, false), id);
    }

    @GetMapping("/deliveries")
    public List<Deliveries.View> deliveries(@Parameter(hidden = true) @AuthenticationPrincipal Principal principal,
                                            @RequestParam(required = false) String tenant,
                                            @RequestParam(required = false) Deliveries.State state,
                                            @RequestParam(required = false) UUID endpointId,
                                            @RequestParam(required = false) UUID eventId,
                                            @RequestParam(defaultValue = "50") @Min(1) @Max(200) int limit,
                                            @RequestParam(defaultValue = "0") @Min(0) @Max(100000) int offset) {
        return deliveries.list(tenant(principal, tenant, true), state, endpointId, eventId, limit, offset);
    }

    @GetMapping("/deliveries/{id}/attempts")
    public List<Deliveries.Attempt> attempts(@Parameter(hidden = true) @AuthenticationPrincipal Principal principal,
                                            @RequestParam(required = false) String tenant, @PathVariable UUID id) {
        return deliveries.attempts(tenant(principal, tenant, true), id);
    }

    @PostMapping("/deliveries/{id}/replay")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Deliveries.View replay(@Parameter(hidden = true) @AuthenticationPrincipal Principal principal,
                                   @RequestParam(required = false) String tenant, @PathVariable UUID id) {
        return deliveries.replay(tenant(principal, tenant, true), id);
    }

    private void validateUrl(String value) {
        try {
            targets.validate(value);
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid webhook URL");
        }
    }

    private static String tenant(Principal principal, String requested, boolean allowAll) {
        if (!principal.admin()) {
            if (requested != null && !requested.equals(principal.tenant())) {
                throw new ResponseStatusException(HttpStatus.FORBIDDEN);
            }
            return principal.tenant();
        }
        if (requested == null && allowAll) {
            return null;
        }
        if (requested == null || !requested.matches("[A-Za-z0-9_-]{1,100}")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "A valid tenant is required");
        }
        return requested;
    }
}
