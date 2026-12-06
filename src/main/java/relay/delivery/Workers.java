package relay.delivery;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import relay.RelaySettings;
import relay.store.DeliveryQueue;
import relay.store.DeliveryQueue.Job;

@Component
public class Workers implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(Workers.class);

    private final RelaySettings settings;
    private final DeliveryQueue queue;
    private final WebhookHttp http;
    private final RateLimits limits;
    private final MeterRegistry metrics;
    private final Timer latency;
    private final Backoff backoff;
    private final AtomicLong depth = new AtomicLong(-1);
    private ExecutorService executor;
    private volatile boolean running;

    public Workers(RelaySettings settings, DeliveryQueue queue, WebhookHttp http, RateLimits limits,
                   MeterRegistry metrics) {
        this.settings = settings;
        this.queue = queue;
        this.http = http;
        this.limits = limits;
        this.metrics = metrics;
        backoff = new Backoff(settings.initialBackoff(), settings.maxBackoff());
        if (settings.apiEnabled()) {
            Gauge.builder("relay.queue.depth", depth, value -> value.get() < 0 ? Double.NaN : value.get())
                    .description("Eligible delivery jobs waiting for a worker").register(metrics);
        }
        latency = Timer.builder("relay.delivery.latency").description("Time from job creation to success")
                .publishPercentileHistogram().register(metrics);
    }

    @Override
    public void start() {
        if (settings.workers() == 0 || running) {
            return;
        }
        running = true;
        executor = Executors.newFixedThreadPool(settings.workers(), Thread.ofVirtual().name("relay-worker-", 0).factory());
        for (int index = 0; index < settings.workers(); index++) {
            executor.submit(this::run);
        }
    }

    @Override
    public void stop() {
        running = false;
        if (executor == null) {
            return;
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(settings.timeout().plusSeconds(2).toMillis(), TimeUnit.MILLISECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Scheduled(fixedDelayString = "${relay.maintenance-ms:2000}")
    void maintenance() {
        if (running) {
            queue.sweep(settings.maxAttempts());
        }
        if (settings.apiEnabled()) {
            try {
                depth.set(queue.depth(settings.maxAttempts()));
            } catch (RuntimeException e) {
                depth.set(-1);
                throw e;
            }
        }
    }

    private void run() {
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                var job = queue.claim(settings.lease(), settings.maxAttempts());
                if (job.isPresent()) {
                    process(job.get());
                    continue;
                }
            } catch (RuntimeException e) {
                log.atError().addKeyValue("error_type", e.getClass().getSimpleName()).log("Worker iteration failed");
            }
            try {
                Thread.sleep(settings.pollMs());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void process(Job job) {
        long wait;
        try {
            wait = limits.waitMillis(job.endpointId(), job.rate());
        } catch (RuntimeException e) {
            metrics.counter("relay.quota.errors").increment();
            wait = 1_000;
        }
        if (wait > 0) {
            queue.defer(job, Duration.ofMillis(wait));
            return;
        }
        if (!queue.canSend(job, settings.timeout())) {
            queue.defer(job, Duration.ofMillis(settings.pollMs()));
            return;
        }
        if (job.attempts() > 1) {
            metrics.counter("relay.delivery.retries").increment();
        }
        var outcome = http.send(job);
        var createdAt = queue.finish(job, outcome, backoff.delay(job.attempts()),
                settings.maxAttempts(), settings.disableAfter());
        if (createdAt.isEmpty()) {
            metrics.counter("relay.lease.lost").increment();
        } else {
            metrics.counter("relay.delivery.attempts", "outcome", outcome.name()).increment();
            if (outcome.success()) {
                latency.record(Duration.between(createdAt.orElseThrow(), OffsetDateTime.now()));
            }
        }
        log.atInfo().addKeyValue("event_id", job.eventId()).addKeyValue("delivery_id", job.id())
                .addKeyValue("attempt", job.attempts()).addKeyValue("outcome", outcome.name())
                .addKeyValue("recorded", createdAt.isPresent()).log("Webhook attempt finished");
    }
}
