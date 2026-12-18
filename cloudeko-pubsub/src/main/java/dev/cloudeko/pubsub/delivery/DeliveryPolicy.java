package dev.cloudeko.pubsub.delivery;

import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest.Action;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Subscription;
import io.vertx.core.Future;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * The delivery rules of one subscription, which every broker applies:
 * <ul>
 * <li>{@code ACCEPT} forgets the delivery.</li>
 * <li>{@code RETRY} makes the delivery due again after {@code minimum_backoff}, doubling with each send up to
 * {@code maximum_backoff}. After {@code maximum_attempts} sends, it moves the event to the dead letter topic instead, with
 * the attribute {@code deadletterreason} {@code attempts}.</li>
 * <li>{@code REJECT} moves the event to the dead letter topic, with the attribute {@code deadletterreason}
 * {@code reject}, or forgets the delivery when the subscription has no dead letter topic.</li>
 * </ul>
 * An event that moves to the dead letter topic also gets the attribute {@code deadlettersource}, the topic of the
 * subscription.
 *
 * @param topic the topic of the subscription
 * @param acknowledgeDeadline how long a lease lasts
 * @param minimumBackoff the wait after the first send
 * @param maximumBackoff the longest wait
 * @param deadLetterTopic the dead letter topic, or {@code null} when the subscription has none
 * @param maximumAttempts the sends before the dead letter topic, or 0 when the subscription has none
 */
public record DeliveryPolicy(String topic, Duration acknowledgeDeadline, Duration minimumBackoff, Duration maximumBackoff,
    String deadLetterTopic, int maximumAttempts) {

  /**
   * The attribute that says why an event moved to the dead letter topic = {@code deadletterreason}
   */
  public static final String DEAD_LETTER_REASON = "deadletterreason";

  /**
   * The attribute that names the topic an event came from = {@code deadlettersource}
   */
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
   * Returns when a lease taken at a time ends.
   *
   * @param leaseTime when the lease starts
   * @return the deadline of the lease
   */
  public Instant toDeadline(Instant leaseTime) {
    return leaseTime.plus(acknowledgeDeadline);
  }

  /**
   * Returns the wait before the next send of a delivery: {@code minimum_backoff} doubled once for each send after the
   * first, and at most {@code maximum_backoff}.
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
   * Applies an action to a delivery, as the rules of the subscription say.
   *
   * @param delivery the delivery
   * @param action {@code ACCEPT}, {@code RETRY} or {@code REJECT}
   * @param time when the action happens: now, or the deadline of a lease that ended
   * @return done once the broker changed the delivery
   */
  public Future<Void> acknowledge(PendingDelivery delivery, Action action, Instant time) {
    return switch (action) {
      case ACCEPT -> delivery.forget();
      case REJECT -> reject(delivery);
      case RETRY -> retry(delivery, time);
      default -> Future.failedFuture(new IllegalArgumentException("Action '" + action + "' is not an action of a"
          + " delivery."));
    };
  }

  private Future<Void> reject(PendingDelivery delivery) {
    if (deadLetterTopic == null) {
      return delivery.forget();
    }
    return delivery.moveToDeadLetter(deadLetterTopic, toDeadLetterAttributes("reject"));
  }

  private Future<Void> retry(PendingDelivery delivery, Instant time) {
    if (deadLetterTopic != null && delivery.getAttempt() >= maximumAttempts) {
      return delivery.moveToDeadLetter(deadLetterTopic, toDeadLetterAttributes("attempts"));
    }
    return delivery.sendAgain(time.plus(toBackoff(delivery.getAttempt())));
  }

  private Map<String, AttributeValue> toDeadLetterAttributes(String reason) {
    return Map.of(DEAD_LETTER_REASON, AttributeValue.newBuilder().setCeString(reason).build(), DEAD_LETTER_SOURCE,
        AttributeValue.newBuilder().setCeString(topic).build());
  }
}
