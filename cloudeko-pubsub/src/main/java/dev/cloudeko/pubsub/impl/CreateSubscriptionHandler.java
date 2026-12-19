package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.DeadLetter;
import dev.cloudeko.pubsub.api.v1.RetryPolicy;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;

final class CreateSubscriptionHandler extends PubSubHandler<Subscription, Subscription> {

  private static final Duration MINIMUM_ACKNOWLEDGE_DEADLINE = Duration.ofSeconds(1);
  private static final Duration DEFAULT_ACKNOWLEDGE_DEADLINE = Duration.ofSeconds(60);
  private static final Duration LONGEST_BACKOFF = Duration.ofSeconds(600);
  private static final Duration DEFAULT_MINIMUM_BACKOFF = Duration.ofSeconds(10);
  private static final Duration DEFAULT_MAXIMUM_BACKOFF = Duration.ofSeconds(600);
  private static final int MAXIMUM_ATTEMPTS = 100;

  @Override
  public void handle(GrpcServerRequest<Subscription, Subscription> request) {
    ServiceBroker broker = getConnection().getBroker();
    request.handler(subscription -> broker.createSubscription(fillIn(subscription))
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }

  private Subscription fillIn(Subscription subscription) {
    checkName("name", subscription.getName());
    checkName("topic", subscription.getTopic());
    RetryPolicy retryPolicy = subscription.getRetryPolicy();
    Duration acknowledgeDeadline = subscription.hasAcknowledgeDeadline()
        ? checkDuration("acknowledge_deadline", subscription.getAcknowledgeDeadline(), MINIMUM_ACKNOWLEDGE_DEADLINE,
            MAXIMUM_ACKNOWLEDGE_DEADLINE)
        : DEFAULT_ACKNOWLEDGE_DEADLINE;
    Duration minimumBackoff = retryPolicy.hasMinimumBackoff()
        ? checkDuration("retry_policy.minimum_backoff", retryPolicy.getMinimumBackoff(), Duration.ZERO, LONGEST_BACKOFF)
        : DEFAULT_MINIMUM_BACKOFF;
    Duration maximumBackoff = retryPolicy.hasMaximumBackoff()
        ? checkDuration("retry_policy.maximum_backoff", retryPolicy.getMaximumBackoff(), Duration.ZERO, LONGEST_BACKOFF)
        : DEFAULT_MAXIMUM_BACKOFF;
    if (maximumBackoff.compareTo(minimumBackoff) < 0) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'retry_policy.maximum_backoff' must not be"
          + " shorter than field 'retry_policy.minimum_backoff'.");
    }
    if (subscription.hasDeadLetter()) {
      checkDeadLetter(subscription.getDeadLetter(), subscription.getTopic());
    }
    return subscription.toBuilder()
        .setAcknowledgeDeadline(com.google.protobuf.Duration.newBuilder()
            .setSeconds(acknowledgeDeadline.getSeconds())
            .setNanos(acknowledgeDeadline.getNano()))
        .setRetryPolicy(RetryPolicy.newBuilder()
            .setMinimumBackoff(com.google.protobuf.Duration.newBuilder()
                .setSeconds(minimumBackoff.getSeconds())
                .setNanos(minimumBackoff.getNano()))
            .setMaximumBackoff(com.google.protobuf.Duration.newBuilder()
                .setSeconds(maximumBackoff.getSeconds())
                .setNanos(maximumBackoff.getNano())))
        .build();
  }

  private void checkDeadLetter(DeadLetter deadLetter, String topic) {
    checkName("dead_letter.topic", deadLetter.getTopic());
    if (deadLetter.getTopic().equals(topic)) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'dead_letter.topic' must not be the topic of the"
          + " subscription, '" + topic + "'.");
    }
    if (deadLetter.getMaximumAttempts() < 1 || deadLetter.getMaximumAttempts() > MAXIMUM_ATTEMPTS) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'dead_letter.maximum_attempts' must be 1 to "
          + MAXIMUM_ATTEMPTS + ", not " + deadLetter.getMaximumAttempts() + ".");
    }
  }
}
