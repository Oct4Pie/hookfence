package relay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigInteger;
import java.time.Duration;
import java.util.SplittableRandom;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import relay.delivery.Backoff;
import relay.delivery.Signatures;
import relay.delivery.TargetPolicy;

class DeliveryPolicyTest {
  @Test
  void signPinnedUtf8Payload() {
    assertThat(
            Signatures.sign(
                "example-secret",
                1700000000L,
                UUID.fromString("84f829c3-32d7-46ac-9e75-72c65af5aa1a"),
                "{\"text\":\"café\"}"))
        .isEqualTo("f29fd41a013a8c80b6654cbd8607f81c62c20b5c2ac86477b82f9f5364d0b2da");
  }

  @Test
  void jitterStaysWithinEachExponentialBandAndCap() {
    var backoff = new Backoff(Duration.ofMillis(100), Duration.ofMillis(250));
    for (int i = 0; i < 50; i++) {
      assertThat(backoff.delay(1).toMillis()).isBetween(50L, 100L);
      assertThat(backoff.delay(2).toMillis()).isBetween(100L, 200L);
      assertThat(backoff.delay(Integer.MAX_VALUE).toMillis()).isBetween(125L, 250L);
    }
  }

  @Test
  void generatedBackoffBandsMatchUnboundedArithmetic() {
    var random = new SplittableRandom(0x5eedL);
    for (int sample = 0; sample < 500; sample++) {
      long maximum = random.nextLong(1, Long.MAX_VALUE);
      long initial =
          Math.min(
              maximum,
              (sample % 2 == 0) ? random.nextLong(1, 10_000) : random.nextLong(1, Long.MAX_VALUE));
      int attempt = random.nextInt(1, 80);
      long upper =
          BigInteger.valueOf(initial)
              .shiftLeft(attempt - 1)
              .min(BigInteger.valueOf(maximum))
              .longValueExact();
      long lower = upper / 2 + upper % 2;
      var backoff = new Backoff(Duration.ofMillis(initial), Duration.ofMillis(maximum));
      assertThat(backoff.delay(attempt).toMillis())
          .as("initial=%d, max=%d, attempt=%d", initial, maximum, attempt)
          .isBetween(lower, upper);
    }
    assertThat(new Backoff(Duration.ofMillis(1), Duration.ofMillis(1)).delay(Integer.MAX_VALUE))
        .isEqualTo(Duration.ofMillis(1));
  }

  @Test
  void leaseMustExceedTimeoutAtDatabasePrecision() {
    Duration timeout = Duration.ofMillis(50);
    assertThatThrownBy(
            () ->
                new RelaySettings(
                    "",
                    "",
                    false,
                    1,
                    100,
                    timeout.plusNanos(999_999),
                    timeout,
                    Duration.ofSeconds(1),
                    Duration.ofSeconds(3),
                    3,
                    3,
                    false,
                    false,
                    ""))
        .isInstanceOf(IllegalArgumentException.class);
    var valid =
        new RelaySettings(
            "",
            "",
            false,
            1,
            100,
            timeout.plusMillis(1),
            timeout,
            Duration.ofSeconds(1),
            Duration.ofSeconds(3),
            3,
            3,
            false,
            false,
            "");
    assertThat(valid.lease().toMillis()).isEqualTo(51);
  }

  @Test
  void productionRejectsPrivateLiteralsAndPlainHttp() {
    var settings =
        new RelaySettings(
            "",
            "",
            true,
            1,
            100,
            Duration.ofSeconds(10),
            Duration.ofSeconds(1),
            Duration.ofSeconds(1),
            Duration.ofSeconds(3),
            3,
            3,
            false,
            false,
            "");
    var policy = new TargetPolicy(settings);
    for (String url :
        new String[] {
          "https://127.0.0.1",
          "https://[::1]",
          "https://[::ffff:10.0.0.1]",
          "https://169.254.169.254",
          "https://100.64.1.1",
          "http://example.com",
          "https://user@example.com",
          "https://example.com#fragment"
        }) {
      assertThatThrownBy(() -> policy.validate(url)).isInstanceOf(IllegalArgumentException.class);
    }
    assertThat(policy.validate("https://example.com/hook").getHost()).isEqualTo("example.com");
  }
}
