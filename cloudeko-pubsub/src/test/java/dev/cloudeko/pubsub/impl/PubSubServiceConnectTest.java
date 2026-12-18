package dev.cloudeko.pubsub.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.cloudeko.pubsub.PubSubService;
import dev.cloudeko.pubsub.PubSubServiceOptions;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.DisconnectRequest;
import dev.cloudeko.pubsub.api.v1.GetStatusRequest;
import dev.cloudeko.pubsub.api.v1.GetStatusResponse;
import dev.cloudeko.pubsub.api.v1.MemoryDriver;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcClient;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.tests.FakeDriver;
import dev.cloudeko.pubsub.tests.ServiceClient;
import dev.cloudeko.pubsub.tests.ServiceFailure;
import dev.cloudeko.pubsub.tests.VertxTest;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PubSubServiceConnectTest extends VertxTest {

  @TempDir
  private Path folder;

  private FakeDriver driver;
  private ServiceClient client;
  private String deploymentId;

  @BeforeEach
  void deploy() throws TimeoutException {
    driver = new FakeDriver();
    deploymentId = vertx.deployVerticle(PubSubService.create(new PubSubServiceOptions().setDataDirectory(folder
        .resolve("data").toString()).setSocket(folder.resolve("pubsub.sock").toString()), List.of(driver))).await(
            TIMEOUT);
    client = new ServiceClient(vertx, folder.resolve("pubsub.sock"));
  }

  @Test
  void sharesOneBackendBetweenConnectionsOfOneSpecification() throws TimeoutException {
    String token = connect("main", "fake://db/events", "hunter2");
    connect("other", "FAKE://DB/EVENTS", "hunter2");

    assertThat(driver.getSpecifications()).containsExactly(new BackendSpecification.Sql("fake://db/events", "anne",
        "hunter2"));
    assertThat(status(token).getConnectionCount()).isEqualTo(2);
    assertThat(status(token).getBackendCount()).isEqualTo(1);
  }

  @Test
  void opensAnotherBackendForAnotherPassword() throws TimeoutException {
    String token = connect("main", "fake://db/events", "hunter2");
    connect("main", "fake://db/events", "hunter3");

    assertThat(driver.getSpecifications()).hasSize(2);
    assertThat(status(token).getBackendCount()).isEqualTo(2);
  }

  @Test
  void closesABackendWithItsLastConnection() throws TimeoutException {
    String observerToken = connect("main", "fake://db/observer", "hunter2");
    String firstToken = connect("main", "fake://db/events", "hunter2");
    String secondToken = connect("main", "fake://db/events", "hunter2");

    disconnect(firstToken);
    assertThat(driver.getCloseCount()).isZero();
    disconnect(secondToken);

    assertThat(driver.getCloseCount()).isEqualTo(1);
    assertThat(status(observerToken).getConnectionCount()).isEqualTo(1);
    assertThat(status(observerToken).getBackendCount()).isEqualTo(1);
  }

  @Test
  void failsWithTheStatusAndTheMessageOfTheDriver() throws TimeoutException {
    String observerToken = connect("main", "fake://db/observer", "hunter2");
    driver.setFailure(new StatusException(GrpcStatus.PERMISSION_DENIED, "The database refused the credentials."));

    assertThatThrownBy(() -> connect("main", "fake://db/events", "hunter2")).isInstanceOfSatisfying(ServiceFailure.class,
        failure -> {
          assertThat(failure.getStatus()).isEqualTo(GrpcStatus.PERMISSION_DENIED);
          assertThat(failure.getMessage()).contains("The database refused the credentials.").doesNotContain(
              "hunter2");
        });
    assertThat(status(observerToken).getBackendCount()).isEqualTo(1);
  }

  @Test
  void opensABackendAgainAfterAFailureToOpen() throws TimeoutException {
    driver.setFailure(new StatusException(GrpcStatus.UNAVAILABLE, "The database cannot be used."));
    assertThatThrownBy(() -> connect("main", "fake://db/events", "hunter2")).isInstanceOf(ServiceFailure.class);

    driver.setFailure(null);
    String token = connect("main", "fake://db/events", "hunter2");

    assertThat(driver.getSpecifications()).hasSize(2);
    assertThat(status(token).getBackendCount()).isEqualTo(1);
  }

  @Test
  void failsWithADriverThatTheServiceHasNotAndNamesIt() {
    assertThatThrownBy(() -> client.send(PubSubServiceGrpcClient.Connect, ConnectRequest.newBuilder().setBroker("main")
        .setMemory(MemoryDriver.getDefaultInstance()).build(), null))
        .isInstanceOfSatisfying(ServiceFailure.class, failure -> {
          assertThat(failure.getStatus()).isEqualTo(GrpcStatus.INVALID_ARGUMENT);
          assertThat(failure.getMessage()).contains("'memory'");
        });
    assertThat(driver.getSpecifications()).isEmpty();
  }

  @Test
  void endsEveryConnectionAndClosesEveryBackendWhenItIsUndeployed() throws TimeoutException {
    connect("main", "fake://db/events", "hunter2");
    connect("main", "fake://db/other", "hunter2");

    vertx.undeploy(deploymentId).await(TIMEOUT);

    assertThat(driver.getCloseCount()).isEqualTo(2);
  }

  private String connect(String broker, String url, String password) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.Connect, ConnectRequest.newBuilder().setBroker(broker).setSql(SqlDriver
        .newBuilder().setUrl(url).setUsername("anne").setPassword(password)).build(), null).getToken();
  }

  private void disconnect(String token) throws TimeoutException {
    client.send(PubSubServiceGrpcClient.Disconnect, DisconnectRequest.getDefaultInstance(), token);
  }

  private GetStatusResponse status(String token) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.GetStatus, GetStatusRequest.getDefaultInstance(), token);
  }
}
