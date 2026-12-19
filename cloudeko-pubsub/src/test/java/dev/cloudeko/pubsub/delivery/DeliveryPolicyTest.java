package dev.cloudeko.pubsub.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.DeadLetter;
import dev.cloudeko.pubsub.api.v1.RetryPolicy;
import dev.cloudeko.pubsub.api.v1.Subscription;
import io.vertx.core.Future;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DeliveryPolicyTest {

  private static final Instant NOW = Instant.parse("2026-12-18T10:00:00Z");

  private static final DeliveryPolicy WITH_DEAD_LETTER = new DeliveryPolicy("orders", Duration.ofSeconds(60), Duration
      .ofSeconds(10), Duration.ofSeconds(600), "dead", 3);

  private static final DeliveryPolicy WITHOUT_DEAD_LETTER = new DeliveryPolicy("orders", Duration.ofSeconds(60),
      Duration.ofSeconds(10), Duration.ofSeconds(600), null, 0);

  @Nested
  class Backoff {

    @ParameterizedTest
    @CsvSource({ "1, 10", "2, 20", "3, 40", "4, 80", "5, 160", "6, 320", "7, 600", "50, 600" })
    void doublesFromTheMinimumUpToTheMaximum(int attempt, long seconds) {
      assertThat(WITH_DEAD_LETTER.toBackoff(attempt)).isEqualTo(Duration.ofSeconds(seconds));
    }

    @Test
    void staysZeroWithAMinimumOfZero() {
      DeliveryPolicy policy = new DeliveryPolicy("orders", Duration.ofSeconds(1), Duration.ZERO, Duration.ofSeconds(
          600), null, 0);

      assertThat(policy.toBackoff(1)).isZero();
      assertThat(policy.toBackoff(20)).isZero();
    }

    @Test
    void staysTheMinimumWhenItIsTheMaximum() {
      DeliveryPolicy policy = new DeliveryPolicy("orders", Duration.ofSeconds(1), Duration.ofSeconds(5), Duration
          .ofSeconds(5), null, 0);

      assertThat(policy.toBackoff(1)).isEqualTo(Duration.ofSeconds(5));
      assertThat(policy.toBackoff(4)).isEqualTo(Duration.ofSeconds(5));
    }
  }

  @Nested
  class Deadline {

    @Test
    void endsALeaseAfterTheAcknowledgeDeadline() {
      assertThat(WITH_DEAD_LETTER.toDeadline(NOW)).isEqualTo(NOW.plusSeconds(60));
    }
  }

  @Nested
  class Subscriptions {

    @Test
    void readsTheRulesOfASubscription() {
      DeliveryPolicy policy = new DeliveryPolicy(Subscription.newBuilder()
          .setName("billing")
          .setTopic("orders")
          .setAcknowledgeDeadline(com.google.protobuf.Duration.newBuilder().setSeconds(30))
          .setRetryPolicy(RetryPolicy.newBuilder()
              .setMinimumBackoff(com.google.protobuf.Duration.newBuilder().setNanos(500_000_000))
              .setMaximumBackoff(com.google.protobuf.Duration.newBuilder().setSeconds(90)))
          .setDeadLetter(DeadLetter.newBuilder().setTopic("dead").setMaximumAttempts(4))
          .build());

      assertThat(policy).isEqualTo(new DeliveryPolicy("orders", Duration.ofSeconds(30), Duration.ofMillis(500),
          Duration.ofSeconds(90), "dead", 4));
    }

    @Test
    void readsASubscriptionWithoutADeadLetterTopic() {
      DeliveryPolicy policy = new DeliveryPolicy(Subscription.newBuilder().setName("billing").setTopic("orders")
          .build());

      assertThat(policy.deadLetterTopic()).isNull();
      assertThat(policy.maximumAttempts()).isZero();
    }
  }

  @Nested
  class Retries {

    @Test
    void sendsADeliveryAgainAfterItsBackoff() {
      RecordingDelivery delivery = new RecordingDelivery(2);

      WITH_DEAD_LETTER.retry(delivery, NOW);

      assertThat(delivery.changes).containsExactly("sendAgain " + NOW.plusSeconds(20));
    }

    @Test
    void movesADeliveryToTheDeadLetterTopicAfterItsMaximumAttempts() {
      RecordingDelivery delivery = new RecordingDelivery(3);

      WITH_DEAD_LETTER.retry(delivery, NOW);

      assertThat(delivery.changes).containsExactly("moveToDeadLetter dead orders 1");
    }

    @Test
    void movesADeliveryPastItsMaximumAttemptsToTheDeadLetterTopic() {
      RecordingDelivery delivery = new RecordingDelivery(4);

      WITH_DEAD_LETTER.retry(delivery, NOW);

      assertThat(delivery.changes).containsExactly("moveToDeadLetter dead orders 1");
    }

    @Test
    void retriesADeliveryOfASubscriptionWithoutADeadLetterTopicForever() {
      RecordingDelivery delivery = new RecordingDelivery(1000);

      WITHOUT_DEAD_LETTER.retry(delivery, NOW);

      assertThat(delivery.changes).containsExactly("sendAgain " + NOW.plusSeconds(600));
    }
  }

  @Nested
  class Deadlines {

    @Test
    void movesTheDeadlineOfALeaseToNowPlusTheDeadline() {
      RecordingDelivery delivery = new RecordingDelivery(1);

      WITH_DEAD_LETTER.setDeadline(delivery, Duration.ofSeconds(30), NOW);

      assertThat(delivery.changes).containsExactly("changeDeadline " + NOW.plusSeconds(30));
    }

    @Test
    void movesTheDeadlineOfALeaseAtItsMaximumAttemptsWithoutARetry() {
      RecordingDelivery delivery = new RecordingDelivery(3);

      WITH_DEAD_LETTER.setDeadline(delivery, Duration.ofMillis(1), NOW);

      assertThat(delivery.changes).containsExactly("changeDeadline " + NOW.plusMillis(1));
    }

    @Test
    void retriesADeliveryForADeadlineOfZero() {
      RecordingDelivery delivery = new RecordingDelivery(1);

      WITH_DEAD_LETTER.setDeadline(delivery, Duration.ZERO, NOW);

      assertThat(delivery.changes).containsExactly("sendAgain " + NOW.plusSeconds(10));
    }

    @Test
    void movesADeliveryToTheDeadLetterTopicForADeadlineOfZeroAfterItsMaximumAttempts() {
      RecordingDelivery delivery = new RecordingDelivery(3);

      WITH_DEAD_LETTER.setDeadline(delivery, Duration.ZERO, NOW);

      assertThat(delivery.changes).containsExactly("moveToDeadLetter dead orders 1");
    }
  }

  private static final class RecordingDelivery implements PendingDelivery {

    private final int attempt;
    private final List<String> changes = new ArrayList<>();

    private RecordingDelivery(int attempt) {
      this.attempt = attempt;
    }

    @Override
    public int getAttempt() {
      return attempt;
    }

    @Override
    public Future<Void> forget() {
      changes.add("forget");
      return Future.succeededFuture();
    }

    @Override
    public Future<Void> changeDeadline(Instant deadline) {
      changes.add("changeDeadline " + deadline);
      return Future.succeededFuture();
    }

    @Override
    public Future<Void> sendAgain(Instant dueTime) {
      changes.add("sendAgain " + dueTime);
      return Future.succeededFuture();
    }

    @Override
    public Future<Void> moveToDeadLetter(String topic, Map<String, AttributeValue> attributes) {
      changes.add("moveToDeadLetter " + topic + " " + attributes.get("deadlettersource").getCeString() + " "
          + attributes.size());
      return Future.succeededFuture();
    }
  }
}
