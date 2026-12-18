package dev.cloudeko.pubsub.client.impl;

import com.google.protobuf.Duration;
import dev.cloudeko.pubsub.api.v1.DeadLetter;
import dev.cloudeko.pubsub.api.v1.RetryPolicy;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.client.SubscriptionOptions;

/**
 * The {@code Subscription} of options.
 *
 * @param options the options
 */
record SubscriptionOptionsRequest(SubscriptionOptions options) {

  /**
   * Returns the subscription, with the fields that the options set.
   *
   * @return the subscription
   * @throws IllegalArgumentException when the name or the topic is missing, or only one of the dead letter topic and
   * the most attempts is set
   */
  Subscription toSubscription() {
    if (options.getName() == null) {
      throw new IllegalArgumentException("Field 'name' is missing.");
    }
    if (options.getTopic() == null) {
      throw new IllegalArgumentException("Field 'topic' is missing.");
    }
    if ((options.getDeadLetterTopic() == null) != (options.getMaximumAttempts() == 0)) {
      throw new IllegalArgumentException("Fields 'deadLetterTopic' and 'maximumAttempts' must be set both or neither.");
    }
    Subscription.Builder subscription = Subscription.newBuilder().setName(options.getName()).setTopic(options
        .getTopic());
    if (options.getAcknowledgeDeadline() > 0) {
      subscription.setAcknowledgeDeadline(toDuration(options.getAcknowledgeDeadline()));
    }
    if (options.getMinimumBackoff() >= 0 || options.getMaximumBackoff() >= 0) {
      RetryPolicy.Builder retryPolicy = RetryPolicy.newBuilder();
      if (options.getMinimumBackoff() >= 0) {
        retryPolicy.setMinimumBackoff(toDuration(options.getMinimumBackoff()));
      }
      if (options.getMaximumBackoff() >= 0) {
        retryPolicy.setMaximumBackoff(toDuration(options.getMaximumBackoff()));
      }
      subscription.setRetryPolicy(retryPolicy);
    }
    if (options.getDeadLetterTopic() != null) {
      subscription.setDeadLetter(DeadLetter.newBuilder().setTopic(options.getDeadLetterTopic()).setMaximumAttempts(options
          .getMaximumAttempts()));
    }
    return subscription.build();
  }

  private Duration toDuration(long milliseconds) {
    return Duration.newBuilder().setSeconds(milliseconds / 1000).setNanos((int) (milliseconds % 1000) * 1_000_000).build();
  }
}
