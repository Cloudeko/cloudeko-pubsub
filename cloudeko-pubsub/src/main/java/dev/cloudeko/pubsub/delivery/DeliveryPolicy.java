package dev.cloudeko.pubsub.delivery;

import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Subscription;
import io.vertx.core.Future;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * Applies a subscription's delivery rules, the same in every broker. An acknowledgment forgets a delivery, also at its
 * last attempt. A new deadline moves the end of its lease, and a deadline of 0 retries it at once. A retry makes it due
 * again after {@code minimum_backoff}, doubled for each later send up to {@code maximum_backoff}. After
 * {@code maximum_attempts} sends, a retry moves the event to the dead letter topic instead, with the attribute
 * {@code deadlettersource} set to the subscription's topic. A lease that ends without an acknowledgment retries its
 * delivery.
 *
 * @param topic the subscription's topic
 * @param acknowledgeDeadline how long a lease lasts
 * @param minimumBackoff the wait after the first send
 * @param maximumBackoff the longest wait
 * @param deadLetterTopic the dead letter topic, or {@code null}
 * @param maximumAttempts the sends before the dead letter topic, or 0 without one
 */
public record DeliveryPolicy(String topic, Duration acknowledgeDeadline, Duration minimumBackoff, Duration maximumBackoff,
    String deadLetterTopic, int maximumAttempts) {

  public static final String DEAD_LETTER_SOURCE = "deadlettersource";

  public DeliveryPolicy(Subscription subscription) {
    this(subscription.getTopic(),
        Duration.ofSeconds(subscription.getAcknowledgeDeadline().getSeconds(),
            subscription.getAcknowledgeDeadline().getNanos()),
        Duration.ofSeconds(subscription.getRetryPolicy().getMinimumBackoff().getSeconds(),
            subscription.getRetryPolicy().getMinimumBackoff().getNanos()),
        Duration.ofSeconds(subscription.getRetryPolicy().getMaximumBackoff().getSeconds(),
            subscription.getRetryPolicy().getMaximumBackoff().getNanos()),
        subscription.hasDeadLetter() ? subscription.getDeadLetter().getTopic() : null,
        subscription.getDeadLetter().getMaximumAttempts());
  }

  /**
   * @param leaseTime when the lease starts
   * @return when the lease ends
   */
  public Instant toDeadline(Instant leaseTime) {
    return leaseTime.plus(acknowledgeDeadline);
  }

  /**
   * Returns the wait before the next send: {@code minimum_backoff}, doubled for each send after the first, and at most
   * {@code maximum_backoff}.
   *
   * @param attempt how many times the delivery was sent, at least 1
   * @return the wait
   */
  public Duration toBackoff(int attempt) {
    Duration backoff = minimumBackoff;
    for (int doubling = 1; doubling < attempt && backoff.compareTo(maximumBackoff) < 0; doubling++) {
      backoff = backoff.multipliedBy(2);
    }
    return backoff.compareTo(maximumBackoff) < 0 ? backoff : maximumBackoff;
  }

  /**
   * Moves the end of a delivery's lease to a time from now, or retries it at once for 0.
   *
   * @param delivery the delivery
   * @param deadline how long from now the lease lasts, 0 or more
   * @param now the time of the call
   * @return done once the broker changed the delivery
   */
  public Future<Void> setDeadline(PendingDelivery delivery, Duration deadline, Instant now) {
    if (deadline.isZero()) {
      return retry(delivery, now);
    }
    return delivery.changeDeadline(now.plus(deadline));
  }

  /**
   * Makes a delivery due after its attempt's backoff, or moves its event to the dead letter topic after
   * {@code maximum_attempts} sends.
   *
   * @param delivery the delivery
   * @param time when the retry happens: now, or when its lease ended
   * @return done once the broker changed the delivery
   */
  public Future<Void> retry(PendingDelivery delivery, Instant time) {
    if (deadLetterTopic != null && delivery.getAttempt() >= maximumAttempts) {
      AttributeValue source = AttributeValue.newBuilder().setCeString(topic).build();
      return delivery.moveToDeadLetter(deadLetterTopic, Map.of(DEAD_LETTER_SOURCE, source));
    }
    return delivery.sendAgain(time.plus(toBackoff(delivery.getAttempt())));
  }
}
