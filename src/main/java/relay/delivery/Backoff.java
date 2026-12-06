package relay.delivery;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

public record Backoff(Duration initial, Duration maximum) {
    public Duration delay(int attempt) {
        long ceiling = cap(attempt);
        long floor = ceiling / 2 + ceiling % 2;
        return Duration.ofMillis(ceiling == floor ? ceiling : ceiling - ThreadLocalRandom.current().nextLong(ceiling - floor + 1));
    }

    long cap(int attempt) {
        long cap = initial.toMillis();
        long max = maximum.toMillis();
        for (int doubling = 1; doubling < attempt && cap < max; doubling++) {
            cap = cap > max / 2 ? max : cap * 2;
        }
        return cap;
    }
}
