package relay.delivery;

import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.time.Instant;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.ManagedHttpClientConnectionFactory;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.config.Http1Config;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.util.Timeout;
import org.springframework.stereotype.Component;
import relay.RelaySettings;
import relay.store.DeliveryQueue.Job;
import relay.store.DeliveryQueue.Outcome;

@Component
public class WebhookHttp {
    private final CloseableHttpClient client;
    private final ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1,
            Thread.ofPlatform().daemon().name("http-deadlines").factory());
    private final RelaySettings settings;
    private final TargetPolicy policy;

    public WebhookHttp(RelaySettings settings, TargetPolicy policy) {
        this.settings = settings;
        this.policy = policy;
        deadlines.setRemoveOnCancelPolicy(true);
        Timeout timeout = Timeout.ofMilliseconds(settings.timeout().toMillis());
        var http1 = Http1Config.custom().setMaxHeaderCount(64).setMaxLineLength(8192).build();
        var connections = ManagedHttpClientConnectionFactory.builder().http1Config(http1).build();
        var manager = PoolingHttpClientConnectionManagerBuilder.create()
                .setConnectionFactory(connections)
                .setMaxConnTotal(Math.max(1, settings.workers()))
                .setMaxConnPerRoute(Math.max(1, settings.workers()))
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setSocketTimeout(timeout).setConnectTimeout(timeout).build())
                .setDnsResolver(new DnsResolver() {
                    @Override
                    public InetAddress[] resolve(String host) throws UnknownHostException {
                        return policy.resolve(host);
                    }

                    @Override
                    public String resolveCanonicalHostname(String host) {
                        return host;
                    }
                }).build();
        client = HttpClients.custom().setConnectionManager(manager)
                .setDefaultRequestConfig(RequestConfig.custom().setResponseTimeout(timeout)
                        .setConnectionRequestTimeout(timeout).build())
                .disableRedirectHandling().disableAutomaticRetries().disableCookieManagement()
                .disableContentCompression().build();
    }

    public Outcome send(Job job) {
        URI url;
        try {
            url = policy.validate(job.url());
        } catch (IllegalArgumentException e) {
            return new Outcome(null, "BLOCKED_URL");
        }
        HttpPost request = new HttpPost(url);
        long timestamp = Instant.now().getEpochSecond();
        request.setHeader("Webhook-Id", job.id().toString());
        request.setHeader("Webhook-Timestamp", Long.toString(timestamp));
        request.setHeader("Webhook-Signature", "v1=" + Signatures.sign(job.secret(), timestamp, job.id(), job.body()));
        request.setEntity(new StringEntity(job.body(), ContentType.APPLICATION_JSON));
        var deadline = deadlines.schedule(request::cancel, settings.timeout().toMillis(), TimeUnit.MILLISECONDS);
        ClassicHttpResponse response = null;
        try {
            response = client.executeOpen(null, request, null);
            int code = response.getCode();
            return new Outcome(code, code >= 200 && code < 300 ? "SUCCESS" : "HTTP_ERROR");
        } catch (IOException e) {
            return new Outcome(null, request.isCancelled() ? "TIMEOUT" : "IO_ERROR");
        } finally {
            deadline.cancel(false);
            // After headers, the status is definitive. Abort any untrusted body and ignore
            // cleanup errors from that cancellation instead of retrying an accepted delivery.
            if (response != null) {
                request.cancel();
                try {
                    response.close();
                } catch (IOException ignored) {
                    // The connection is already cancelled.
                }
            }
        }
    }

    @PreDestroy
    void close() throws IOException {
        deadlines.shutdownNow();
        client.close();
    }
}
