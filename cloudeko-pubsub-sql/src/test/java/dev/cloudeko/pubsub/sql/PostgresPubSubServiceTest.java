package dev.cloudeko.pubsub.sql;

import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.tests.PubSubServiceTest;
import io.vertx.grpc.common.GrpcStatus;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers(disabledWithoutDocker = true)
class PostgresPubSubServiceTest extends PubSubServiceTest {

  private static final int PORT = 5432;

  @Container
  private static final PostgreSQLContainer CONTAINER = new PostgreSQLContainer(
      System.getProperty("cloudeko.pubsub.test.postgres.image", "postgres:17-alpine")).withPassword("Container-Pa55-w0rd");

  @BeforeEach
  void emptyDatabase() throws TimeoutException {
    new ServerDatabase(sqlDriver().getUrl(), CONTAINER.getUsername(), CONTAINER.getPassword()).empty(vertx);
  }

  @Override
  protected List<Driver> createDrivers() {
    return List.of(new dev.cloudeko.pubsub.sql.SqlDriver());
  }

  @Override
  protected ConnectRequest.Builder connectRequest() {
    return ConnectRequest.newBuilder().setSql(sqlDriver().setPassword(CONTAINER.getPassword()));
  }

  @Override
  protected boolean hasEventsAfterRestart() {
    return true;
  }

  @Override
  protected ConnectRequest.Builder wrongPasswordRequest() {
    return ConnectRequest.newBuilder().setBroker("main").setSql(sqlDriver().setPassword(PASSWORD));
  }

  @Test
  void failsWithAWrongPassword() throws TimeoutException {
    start();

    assertFails(() -> connect(wrongPasswordRequest()), GrpcStatus.PERMISSION_DENIED,
        "refused the credentials of user '" + CONTAINER.getUsername() + "'");
  }

  @Test
  void failsWithADatabaseThatDoesNotRun() throws TimeoutException {
    start();

    assertFails(() -> connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl(
        "postgresql://127.0.0.1:1/events").setUsername("anne"))), GrpcStatus.UNAVAILABLE,
        "'postgresql://127.0.0.1:1/events' cannot be used.");
  }

  private SqlDriver.Builder sqlDriver() {
    return SqlDriver.newBuilder().setUrl("postgresql://" + CONTAINER.getHost() + ":" + CONTAINER.getMappedPort(PORT) + "/"
        + CONTAINER.getDatabaseName()).setUsername(CONTAINER.getUsername());
  }
}
