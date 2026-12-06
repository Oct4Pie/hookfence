package relay.delivery;

import java.util.List;
import java.util.UUID;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class RateLimits {
    private static final DefaultRedisScript<Long> ACQUIRE = new DefaultRedisScript<>("""
            local now = redis.call('TIME')
            local second = now[1]
            if redis.call('HGET', KEYS[1], 'second') ~= second then
                redis.call('HSET', KEYS[1], 'second', second, 'used', 0)
                redis.call('PEXPIRE', KEYS[1], 2000)
            end
            if tonumber(redis.call('HGET', KEYS[1], 'used')) >= tonumber(ARGV[1]) then
                return 1000 - math.floor(tonumber(now[2]) / 1000)
            end
            redis.call('HINCRBY', KEYS[1], 'used', 1)
            return 0
            """, Long.class);

    private final StringRedisTemplate redis;

    public RateLimits(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public long waitMillis(UUID endpointId, int limit) {
        Long wait = redis.execute(ACQUIRE, List.of("relay:rate:" + endpointId), Integer.toString(limit));
        if (wait == null) {
            throw new IllegalStateException("Redis quota returned no decision");
        }
        return wait;
    }
}
