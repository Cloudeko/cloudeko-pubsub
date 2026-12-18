package dev.cloudeko.pubsub.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class ConnectOptionsTest {

  private static final ConnectOptions OPTIONS = new ConnectOptions()
      .setDriver(BrokerDriver.SQL)
      .setUrl("postgresql://db:5432/events")
      .setUsername("anne")
      .setPassword("hunter2")
      .setIdleTimeout(60_000);

  @Test
  void neverWritesThePasswordToItsJson() {
    assertThat(OPTIONS.toJson()).isEqualTo(new JsonObject()
        .put("driver", "SQL")
        .put("url", "postgresql://db:5432/events")
        .put("username", "anne")
        .put("idleTimeout", 60_000L));
  }

  @Test
  void neverShowsThePasswordInToString() {
    assertThat(OPTIONS.toString()).contains("anne").doesNotContain("hunter2");
  }

  @Test
  void neverReadsAPasswordFromJson() {
    ConnectOptions options = new ConnectOptions(OPTIONS.toJson().put("password", "hunter2"));

    assertThat(options.getPassword()).isNull();
    assertThat(options.getUrl()).isEqualTo("postgresql://db:5432/events");
  }

  @Test
  void copiesEveryOptionWithThePassword() {
    ConnectOptions copy = new ConnectOptions(OPTIONS);

    assertThat(copy.getPassword()).isEqualTo("hunter2");
    assertThat(copy.toJson()).isEqualTo(OPTIONS.toJson());
  }

  @Test
  void hasNothingSetUntilItIsSet() {
    ConnectOptions options = new ConnectOptions();

    assertThat(options.getDriver()).isNull();
    assertThat(options.getUrl()).isNull();
    assertThat(options.getUsername()).isNull();
    assertThat(options.getPassword()).isNull();
    assertThat(options.getIdleTimeout()).isZero();
  }

  @Test
  void failsWithNoDriver() {
    assertThatThrownBy(() -> new ConnectOptions().setDriver(null)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'driver'");
  }

  @ParameterizedTest
  @NullAndEmptySource
  void failsWithAnEmptyValue(String text) {
    assertThatThrownBy(() -> new ConnectOptions().setUrl(text)).hasMessageContaining("'url'");
    assertThatThrownBy(() -> new ConnectOptions().setUsername(text)).hasMessageContaining("'username'");
    assertThatThrownBy(() -> new ConnectOptions().setPassword(text)).hasMessageContaining("'password'");
  }

  @ParameterizedTest
  @ValueSource(longs = { 0, -1 })
  void failsWithAnIdleTimeoutOf(long idleTimeout) {
    assertThatThrownBy(() -> new ConnectOptions().setIdleTimeout(idleTimeout)).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("'idleTimeout'");
  }
}
