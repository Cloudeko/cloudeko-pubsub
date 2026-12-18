package dev.cloudeko.pubsub.api;

import dev.cloudeko.pubsub.api.v1.DeadLetter;
import dev.cloudeko.pubsub.api.v1.RetryPolicy;
import dev.cloudeko.pubsub.api.v1.Subscription;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;

/**
 * A checked subscription of a {@code CreateSubscription}, with every unset field filled in: an {@code acknowledge_deadline} of
 * 60 s, and a {@code retry_policy} of 10 s doubling to 600 s. Two subscriptions with the same settings are equal.
 *
 * @param subscription the subscription, with every unset field filled in
 * @throws StatusException {@code INVALID_ARGUMENT}, naming the field, when the subscription is not valid
 */
public record SubscriptionSettings(Subscription subscription) {

  private static final DurationRange ACKNOWLEDGE_DEADLINE = new DurationRange("acknowledge_deadline", Duration.ofSeconds(1),
      Duration
          .ofSeconds(600),
      Duration.ofSeconds(60));
  private static final DurationRange MINIMUM_BACKOFF = new DurationRange("retry_policy.minimum_backoff",
      Duration.ZERO, Duration.ofSeconds(600), Duration.ofSeconds(10));
  private static final DurationRange MAXIMUM_BACKOFF = new DurationRange("retry_policy.maximum_backoff",
      Duration.ZERO, Duration.ofSeconds(600), Duration.ofSeconds(600));
  private static final int MAXIMUM_ATTEMPTS = 100;

  public SubscriptionSettings {
    new ResourceName("name", subscription.getName());
    new ResourceName("topic", subscription.getTopic());
    RetryPolicy retryPolicy = subscription.getRetryPolicy();
    com.google.protobuf.Duration acknowledgeDeadline = ACKNOWLEDGE_DEADLINE.toProtobuf(subscription
        .hasAcknowledgeDeadline(), subscription.getAcknowledgeDeadline());
    com.google.protobuf.Duration minimumBackoff = MINIMUM_BACKOFF.toProtobuf(retryPolicy.hasMinimumBackoff(),
        retryPolicy.getMinimumBackoff());
    com.google.protobuf.Duration maximumBackoff = MAXIMUM_BACKOFF.toProtobuf(retryPolicy.hasMaximumBackoff(),
        retryPolicy.getMaximumBackoff());
    Subscription.Builder settings = subscription.toBuilder()
        .setAcknowledgeDeadline(acknowledgeDeadline)
        .setRetryPolicy(RetryPolicy.newBuilder().setMinimumBackoff(minimumBackoff).setMaximumBackoff(maximumBackoff));
    Duration minimum = MINIMUM_BACKOFF.toDuration(true, minimumBackoff);
    if (MAXIMUM_BACKOFF.toDuration(true, maximumBackoff).compareTo(minimum) < 0) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'retry_policy.maximum_backoff' must not be"
          + " shorter than field 'retry_policy.minimum_backoff'.");
    }
    if (subscription.hasDeadLetter()) {
      DeadLetter deadLetter = subscription.getDeadLetter();
      new ResourceName("dead_letter.topic", deadLetter.getTopic());
      if (deadLetter.getTopic().equals(subscription.getTopic())) {
        throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'dead_letter.topic' must not be the topic of"
            + " the subscription, '" + subscription.getTopic() + "'.");
      }
      if (deadLetter.getMaximumAttempts() < 1 || deadLetter.getMaximumAttempts() > MAXIMUM_ATTEMPTS) {
        throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'dead_letter.maximum_attempts' must be 1 to "
            + MAXIMUM_ATTEMPTS + ", not " + deadLetter.getMaximumAttempts() + ".");
      }
    }
    subscription = settings.build();
  }
}
