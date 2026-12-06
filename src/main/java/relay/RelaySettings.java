package relay;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("relay")
public record RelaySettings(String tenantKeys, String adminKey, boolean apiEnabled, int workers, long pollMs,
                            Duration lease, Duration timeout, Duration initialBackoff, Duration maxBackoff,
                            int maxAttempts, int disableAfter, boolean allowPrivateHttp,
                            boolean kafkaEnabled, String kafkaTopic) {
    public RelaySettings {
        if (workers < 0 || pollMs < 1 || timeout.toMillis() < 1 || lease.toMillis() <= timeout.toMillis()
                || initialBackoff.toMillis() < 1 || maxBackoff.compareTo(initialBackoff) < 0
                || maxAttempts < 1 || disableAfter < 1) {
            throw new IllegalArgumentException("Invalid relay worker settings");
        }
    }
}
