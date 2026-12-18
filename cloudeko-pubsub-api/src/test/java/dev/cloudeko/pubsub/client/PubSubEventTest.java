package dev.cloudeko.pubsub.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.vertx.core.buffer.Buffer;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PubSubEventTest {

  private static final PubSubEvent EVENT = new PubSubEvent()
      .setId("order-1")
      .setSource("/orders")
      .setType("com.example.order.created")
      .setSubject("order 1")
      .setTime(Instant.parse("2026-12-18T10:00:00Z"))
      .setDataContentType("text/plain")
      .setData(Buffer.buffer("first"))
      .addAttribute("tenant", "acme");

  @Test
  void readsAndWritesItsJson() {
    PubSubEvent copy = new PubSubEvent(EVENT.toJson());

    assertThat(copy.toJson()).isEqualTo(EVENT.toJson());
    assertThat(copy.getData()).isEqualTo(Buffer.buffer("first"));
    assertThat(copy.getTime()).isEqualTo(Instant.parse("2026-12-18T10:00:00Z"));
    assertThat(copy.getAttributes()).containsExactly(Map.entry("tenant", "acme"));
  }

  @Test
  void copiesTheEventAndItsData() {
    PubSubEvent copy = new PubSubEvent(EVENT);

    copy.getData().setByte(0, (byte) 'F');
    copy.addAttribute("region", "eu");

    assertThat(EVENT.getData()).isEqualTo(Buffer.buffer("first"));
    assertThat(EVENT.getAttributes()).containsOnlyKeys("tenant");
  }

  @ParameterizedTest
  @ValueSource(strings = { "id", "source", "specversion", "type", "subject", "time", "datacontenttype", "data" })
  void failsWithAnAttributeThatIsAField(String name) {
    assertThatThrownBy(() -> new PubSubEvent().addAttribute(name, "x")).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'" + name + "'");
    assertThatThrownBy(() -> new PubSubEvent().setAttributes(Map.of(name, "x"))).isInstanceOf(
        IllegalArgumentException.class);
  }

  @Test
  void replacesItsAttributes() {
    PubSubEvent event = new PubSubEvent().addAttribute("tenant", "acme");

    event.setAttributes(Map.of("region", "eu"));

    assertThat(event.getAttributes()).containsExactly(Map.entry("region", "eu"));
  }
}
