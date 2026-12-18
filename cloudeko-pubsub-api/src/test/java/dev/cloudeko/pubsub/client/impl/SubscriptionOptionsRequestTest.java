package dev.cloudeko.pubsub.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.client.SubscriptionOptions;
import org.junit.jupiter.api.Test;

class SubscriptionOptionsRequestTest {

  @Test
  void leavesTheRulesThatAreNotSetToTheService() {
    Subscription subscription = new SubscriptionOptionsRequest(new SubscriptionOptions().setName("billing").setTopic(
        "orders")).toSubscription();

    assertThat(subscription).isEqualTo(Subscription.newBuilder().setName("billing").setTopic("orders").build());
  }

  @Test
  void setsEveryRuleThatIsSet() {
    Subscription subscription = new SubscriptionOptionsRequest(new SubscriptionOptions().setName("billing").setTopic(
        "orders").setAcknowledgeDeadline(1_500).setMinimumBackoff(0).setDeadLetterTopic("dead").setMaximumAttempts(3))
        .toSubscription();

    assertThat(subscription.getAcknowledgeDeadline().getSeconds()).isEqualTo(1);
    assertThat(subscription.getAcknowledgeDeadline().getNanos()).isEqualTo(500_000_000);
    assertThat(subscription.getRetryPolicy().hasMinimumBackoff()).isTrue();
    assertThat(subscription.getRetryPolicy().getMinimumBackoff().getSeconds()).isZero();
    assertThat(subscription.getRetryPolicy().hasMaximumBackoff()).isFalse();
    assertThat(subscription.getDeadLetter().getTopic()).isEqualTo("dead");
    assertThat(subscription.getDeadLetter().getMaximumAttempts()).isEqualTo(3);
  }

  @Test
  void failsWithoutANameOrATopic() {
    assertThatThrownBy(() -> new SubscriptionOptionsRequest(new SubscriptionOptions().setTopic("orders")).toSubscription())
        .hasMessageContaining("'name'");
    assertThatThrownBy(() -> new SubscriptionOptionsRequest(new SubscriptionOptions().setName("billing")).toSubscription())
        .hasMessageContaining("'topic'");
  }

  @Test
  void failsWithOnlyOneOfTheDeadLetterTopicAndTheMaximumAttempts() {
    assertThatThrownBy(() -> new SubscriptionOptionsRequest(new SubscriptionOptions().setName("billing").setTopic("orders")
        .setDeadLetterTopic("dead")).toSubscription()).hasMessageContaining("'deadLetterTopic'", "'maximumAttempts'");
    assertThatThrownBy(() -> new SubscriptionOptionsRequest(new SubscriptionOptions().setName("billing").setTopic("orders")
        .setMaximumAttempts(3)).toSubscription()).hasMessageContaining("'deadLetterTopic'", "'maximumAttempts'");
  }
}
