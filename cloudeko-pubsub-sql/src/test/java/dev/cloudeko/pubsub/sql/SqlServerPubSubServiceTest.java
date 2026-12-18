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
import org.testcontainers.mssqlserver.MSSQLServerContainer;

@Testcontainers(disabledWithoutDocker = true)
class SqlServerPubSubServiceTest extends PubSubServiceTest {

  private static final int PORT = 1433;

  @Container
  private static final MSSQLServerContainer CONTAINER = new MSSQLServerContainer(
      System.getProperty("cloudeko.pubsub.test.sqlserver.image", "mcr.microsoft.com/mssql/server:2022-latest")).acceptLicense();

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
        "sqlserver://127.0.0.1:1/events").setUsername("anne"))), GrpcStatus.UNAVAILABLE,
        "'sqlserver://127.0.0.1:1/events' cannot be used.");
  }

  private SqlDriver.Builder sqlDriver() {
    return SqlDriver.newBuilder().setUrl("sqlserver://" + CONTAINER.getHost() + ":" + CONTAINER.getMappedPort(PORT) + "/"
        + "master").setUsername(CONTAINER.getUsername());
  }
}
