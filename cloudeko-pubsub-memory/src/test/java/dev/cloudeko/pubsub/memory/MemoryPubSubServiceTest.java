package dev.cloudeko.pubsub.memory;

import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.tests.PubSubServiceTest;
import io.vertx.grpc.common.GrpcStatus;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

class MemoryPubSubServiceTest extends PubSubServiceTest {

  @Override
  protected List<Driver> createDrivers() {
    return List.of(new MemoryDriver());
  }

  @Override
  protected ConnectRequest.Builder connectRequest() {
    return ConnectRequest.newBuilder().setMemory(dev.cloudeko.pubsub.api.v1.MemoryDriver.getDefaultInstance());
  }

  @Override
  protected boolean hasEventsAfterRestart() {
    return false;
  }

  @Override
  protected ConnectRequest.Builder wrongPasswordRequest() {
    return ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl("postgresql://db/events")
        .setUsername("anne").setPassword(PASSWORD));
  }

  @Test
  void failsWithADriverThatTheServiceHasNotAndNamesIt() throws TimeoutException {
    start();

    assertFails(() -> connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl(
        "sqlite:events.db"))), GrpcStatus.INVALID_ARGUMENT, "'sql'");
  }
}
