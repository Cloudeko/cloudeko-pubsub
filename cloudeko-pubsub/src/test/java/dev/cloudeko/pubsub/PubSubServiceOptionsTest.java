package dev.cloudeko.pubsub;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;

class PubSubServiceOptionsTest {

  @Test
  void hasNoDataFolderAndNoSocketUntilTheyAreSet() {
    PubSubServiceOptions options = new PubSubServiceOptions();

    assertThat(options.getDataDirectory()).isNull();
    assertThat(options.getSocket()).isNull();
  }

  @Test
  void readsAndWritesItsJson() {
    PubSubServiceOptions options = new PubSubServiceOptions().setDataDirectory("/data").setSocket("/run/pubsub.sock");

    PubSubServiceOptions copy = new PubSubServiceOptions(options.toJson());

    assertThat(options.toJson()).isEqualTo(new JsonObject().put("dataDirectory", "/data").put("socket",
        "/run/pubsub.sock"));
    assertThat(copy.getDataDirectory()).isEqualTo("/data");
    assertThat(copy.getSocket()).isEqualTo("/run/pubsub.sock");
  }

  @Test
  void copiesEveryOption() {
    PubSubServiceOptions copy = new PubSubServiceOptions(new PubSubServiceOptions().setDataDirectory("/data")
        .setSocket("/run/pubsub.sock"));

    assertThat(copy.toJson()).isEqualTo(new JsonObject().put("dataDirectory", "/data").put("socket",
        "/run/pubsub.sock"));
  }

  @ParameterizedTest
  @NullAndEmptySource
  void failsWithADataFolderOf(String dataDirectory) {
    assertThatThrownBy(() -> new PubSubServiceOptions().setDataDirectory(dataDirectory))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'dataDirectory'");
  }

  @ParameterizedTest
  @NullAndEmptySource
  void failsWithASocketOf(String socket) {
    assertThatThrownBy(() -> new PubSubServiceOptions().setSocket(socket))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'socket'");
  }
}
