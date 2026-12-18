package dev.cloudeko.pubsub.client.impl;

import com.google.protobuf.Duration;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.MemoryDriver;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.client.BrokerDriver;
import dev.cloudeko.pubsub.client.ConnectOptions;

/**
 * The {@code Connect} of a broker and its options.
 *
 * @param broker the name of the broker
 * @param options the options
 */
record ConnectOptionsRequest(String broker, ConnectOptions options) {

  /**
   * Returns the request.
   *
   * @return the request
   * @throws IllegalArgumentException when the driver is missing, or a field is set that the driver does not take
   */
  ConnectRequest toRequest() {
    if (options.getDriver() == null) {
      throw new IllegalArgumentException("Field 'driver' is missing.");
    }
    ConnectRequest.Builder request = ConnectRequest.newBuilder().setBroker(broker);
    if (options.getIdleTimeout() > 0) {
      request.setIdleTimeout(Duration.newBuilder().setSeconds(options.getIdleTimeout() / 1000).setNanos((int) (options
          .getIdleTimeout() % 1000) * 1_000_000));
    }
    if (options.getDriver() == BrokerDriver.MEMORY) {
      if (options.getUrl() != null || options.getUsername() != null || options.getPassword() != null) {
        throw new IllegalArgumentException("Fields 'url', 'username' and 'password' must not be set for the driver"
            + " 'MEMORY'.");
      }
      return request.setMemory(MemoryDriver.getDefaultInstance()).build();
    }
    if (options.getUrl() == null) {
      throw new IllegalArgumentException("Field 'url' is missing.");
    }
    SqlDriver.Builder sql = SqlDriver.newBuilder().setUrl(options.getUrl());
    if (options.getUsername() != null) {
      sql.setUsername(options.getUsername());
    }
    if (options.getPassword() != null) {
      sql.setPassword(options.getPassword());
    }
    return request.setSql(sql).build();
  }
}
