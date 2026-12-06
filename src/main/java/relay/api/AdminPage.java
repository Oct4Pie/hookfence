package relay.api;

import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import relay.store.Deliveries;

@Controller
@ConditionalOnProperty(name = "relay.api-enabled", havingValue = "true")
public class AdminPage {
    private final Deliveries deliveries;

    public AdminPage(Deliveries deliveries) {
        this.deliveries = deliveries;
    }

    @GetMapping("/admin")
    String list(@RequestParam(required = false) String tenant,
                @RequestParam(required = false) Deliveries.State state,
                @RequestParam(defaultValue = "0") int offset, Model model) {
        int start = Math.max(0, Math.min(offset, 100_000));
        String tenantFilter = tenant == null || tenant.isBlank() ? null : tenant;
        model.addAttribute("deliveries", deliveries.list(tenantFilter, state, null, null, 51, start));
        model.addAttribute("tenant", tenantFilter);
        model.addAttribute("state", state);
        model.addAttribute("states", Deliveries.State.values());
        model.addAttribute("offset", start);
        return "deliveries";
    }

    @GetMapping("/admin/deliveries/{id}")
    String detail(@PathVariable UUID id, Model model) {
        model.addAttribute("delivery", deliveries.get(null, id));
        model.addAttribute("attempts", deliveries.attempts(null, id));
        return "attempts";
    }

    @PostMapping("/admin/deliveries/{id}/replay")
    String replay(@PathVariable UUID id) {
        return "redirect:/admin/deliveries/" + deliveries.replay(null, id).id();
    }
}
