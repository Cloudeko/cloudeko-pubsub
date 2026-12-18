package dev.cloudeko.pubsub.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.client.BrokerDriver;
import dev.cloudeko.pubsub.client.ConnectOptions;
import org.junit.jupiter.api.Test;

class ConnectOptionsRequestTest {

  @Test
  void connectsToTheMemory() {
    ConnectRequest request = new ConnectOptionsRequest("main", new ConnectOptions().setDriver(BrokerDriver.MEMORY))
        .toRequest();

    assertThat(request.getBroker()).isEqualTo("main");
    assertThat(request.hasMemory()).isTrue();
    assertThat(request.hasIdleTimeout()).isFalse();
  }

  @Test
  void connectsToADatabaseWithItsCredentials() {
    ConnectRequest request = new ConnectOptionsRequest("main", new ConnectOptions().setDriver(BrokerDriver.SQL).setUrl(
        "postgresql://db/events").setUsername("anne").setPassword("hunter2").setIdleTimeout(90_500)).toRequest();

    assertThat(request.getSql().getUrl()).isEqualTo("postgresql://db/events");
    assertThat(request.getSql().getUsername()).isEqualTo("anne");
    assertThat(request.getSql().getPassword()).isEqualTo("hunter2");
    assertThat(request.getIdleTimeout().getSeconds()).isEqualTo(90);
    assertThat(request.getIdleTimeout().getNanos()).isEqualTo(500_000_000);
  }

  @Test
  void connectsToADatabaseWithoutCredentials() {
    ConnectRequest request = new ConnectOptionsRequest("main", new ConnectOptions().setDriver(BrokerDriver.SQL).setUrl(
        "sqlite:events.db")).toRequest();

    assertThat(request.getSql().getUsername()).isEmpty();
    assertThat(request.getSql().getPassword()).isEmpty();
  }

  @Test
  void failsWithoutADriver() {
    assertThatThrownBy(() -> new ConnectOptionsRequest("main", new ConnectOptions()).toRequest()).hasMessageContaining(
        "'driver'");
  }

  @Test
  void failsWithoutAUrlForADatabase() {
    assertThatThrownBy(() -> new ConnectOptionsRequest("main", new ConnectOptions().setDriver(BrokerDriver.SQL))
        .toRequest()).hasMessageContaining("'url'");
  }

  @Test
  void failsWithAUrlOrCredentialsForTheMemory() {
    assertThatThrownBy(() -> new ConnectOptionsRequest("main", new ConnectOptions().setDriver(BrokerDriver.MEMORY).setUrl(
        "sqlite:events.db")).toRequest()).hasMessageContaining("'MEMORY'");
    assertThatThrownBy(() -> new ConnectOptionsRequest("main", new ConnectOptions().setDriver(BrokerDriver.MEMORY)
        .setPassword("hunter2")).toRequest()).hasMessageContaining("'MEMORY'").hasMessageNotContaining("hunter2");
  }
}
