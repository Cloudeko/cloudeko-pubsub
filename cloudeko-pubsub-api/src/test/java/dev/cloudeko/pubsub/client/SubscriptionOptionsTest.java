package dev.cloudeko.pubsub.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;

class SubscriptionOptionsTest {

  @Test
  void hasNoRulesUntilTheyAreSet() {
    SubscriptionOptions options = new SubscriptionOptions();

    assertThat(options.getAcknowledgeDeadline()).isZero();
    assertThat(options.getMinimumBackoff()).isEqualTo(-1);
    assertThat(options.getMaximumBackoff()).isEqualTo(-1);
    assertThat(options.getDeadLetterTopic()).isNull();
    assertThat(options.getMaximumAttempts()).isZero();
  }

  @Test
  void readsAndWritesItsJson() {
    SubscriptionOptions options = new SubscriptionOptions().setName("billing").setTopic("orders").setAcknowledgeDeadline(
        30_000).setMinimumBackoff(0).setMaximumBackoff(5_000).setDeadLetterTopic("dead").setMaximumAttempts(3);

    JsonObject json = options.toJson();

    assertThat(json).isEqualTo(new JsonObject().put("name", "billing").put("topic", "orders").put("acknowledgeDeadline",
        30_000L).put("minimumBackoff", 0L).put("maximumBackoff", 5_000L).put("deadLetterTopic", "dead").put(
            "maximumAttempts", 3));
    assertThat(new SubscriptionOptions(json).toJson()).isEqualTo(json);
    assertThat(new SubscriptionOptions(options).toJson()).isEqualTo(json);
  }

  @ParameterizedTest
  @NullAndEmptySource
  void failsWithAnEmptyName(String text) {
    assertThatThrownBy(() -> new SubscriptionOptions().setName(text)).hasMessageContaining("'name'");
    assertThatThrownBy(() -> new SubscriptionOptions().setTopic(text)).hasMessageContaining("'topic'");
    assertThatThrownBy(() -> new SubscriptionOptions().setDeadLetterTopic(text)).hasMessageContaining(
        "'deadLetterTopic'");
  }

  @Test
  void failsWithATimeOutOfRange() {
    assertThatThrownBy(() -> new SubscriptionOptions().setAcknowledgeDeadline(0)).hasMessageContaining("'acknowledgeDeadline'");
    assertThatThrownBy(() -> new SubscriptionOptions().setMinimumBackoff(-1)).hasMessageContaining(
        "'minimumBackoff'");
    assertThatThrownBy(() -> new SubscriptionOptions().setMaximumBackoff(-1)).hasMessageContaining(
        "'maximumBackoff'");
    assertThatThrownBy(() -> new SubscriptionOptions().setMaximumAttempts(0)).hasMessageContaining("'maximumAttempts'");
  }

  @Test
  void takesABackoffOfZero() {
    assertThat(new SubscriptionOptions().setMinimumBackoff(0).setMaximumBackoff(0).getMaximumBackoff()).isZero();
  }
}
