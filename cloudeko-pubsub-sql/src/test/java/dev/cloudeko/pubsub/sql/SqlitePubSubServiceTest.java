package dev.cloudeko.pubsub.sql;

import static org.assertj.core.api.Assertions.assertThat;

import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.tests.PubSubServiceTest;
import io.vertx.grpc.common.GrpcStatus;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

class SqlitePubSubServiceTest extends PubSubServiceTest {

  @Override
  protected List<Driver> createDrivers() {
    return List.of(new dev.cloudeko.pubsub.sql.SqlDriver());
  }

  @Override
  protected ConnectRequest.Builder connectRequest() {
    return ConnectRequest.newBuilder().setSql(SqlDriver.newBuilder().setUrl("sqlite:events.db"));
  }

  @Override
  protected boolean hasEventsAfterRestart() {
    return true;
  }

  @Override
  protected ConnectRequest.Builder wrongPasswordRequest() {
    return ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl("sqlite:events.db")
        .setPassword(PASSWORD));
  }

  @Test
  void writesTheFileOfABrokerInTheDataFolder() throws TimeoutException {
    start();

    connect();

    assertThat(folder.resolve("data/events.db")).isRegularFile();
  }

  @Test
  void sharesOneBackendBetweenTwoWaysOfWritingOnePath() throws TimeoutException {
    start();

    String token = connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl(
        "sqlite:events.db")));
    connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl(
        "sqlite:./sub/../events.db")));

    assertThat(status(token).getBackendCount()).isEqualTo(1);
  }

  @Test
  void failsWithCredentials() throws TimeoutException {
    start();

    assertFails(() -> connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl(
        "sqlite:events.db").setUsername("anne"))), GrpcStatus.INVALID_ARGUMENT, "'sql.username'");
    assertFails(() -> connect(wrongPasswordRequest()), GrpcStatus.INVALID_ARGUMENT, "'sql.password'");
  }

  @Test
  void failsWithAFileInAMissingFolder() throws TimeoutException {
    start();

    assertFails(() -> connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl(
        "sqlite:missing/events.db"))), GrpcStatus.UNAVAILABLE, "cannot be used.");
  }

  @Test
  void failsWithASchemeThatNoDatabaseHasAndNamesIt() throws TimeoutException {
    start();

    assertFails(() -> connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl(
        "oracle://db/events").setUsername("anne"))), GrpcStatus.INVALID_ARGUMENT, "'oracle'", "'sqlite'");
  }

  @Test
  void opensAFileWhoseTablesExist() throws TimeoutException {
    start();
    disconnect(connect());

    assertThat(connect()).isNotEmpty();
  }
}
