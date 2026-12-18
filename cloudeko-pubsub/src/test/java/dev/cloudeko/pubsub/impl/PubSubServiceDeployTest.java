package dev.cloudeko.pubsub.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.cloudeko.pubsub.PubSubService;
import dev.cloudeko.pubsub.PubSubServiceOptions;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.GetStatusRequest;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcClient;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.tests.FakeDriver;
import dev.cloudeko.pubsub.tests.ServiceClient;
import dev.cloudeko.pubsub.tests.VertxTest;
import io.vertx.core.file.FileSystemException;
import java.io.IOException;
import java.net.SocketException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PubSubServiceDeployTest extends VertxTest {

  @TempDir
  private Path folder;

  @Test
  void createsTheDataFolderAndOpensTheSocket() throws TimeoutException {
    deploy(folder.resolve("a/b/data"), folder.resolve("pubsub.sock"));

    assertThat(folder.resolve("a/b/data")).isDirectory().isEmptyDirectory();
    assertThat(status(folder.resolve("pubsub.sock"))).isNotEmpty();
  }

  @Test
  void replacesAFileAtThePathOfTheSocket() throws TimeoutException, IOException {
    Files.writeString(folder.resolve("pubsub.sock"), "left by a crash");

    deploy(folder.resolve("data"), folder.resolve("pubsub.sock"));

    assertThat(status(folder.resolve("pubsub.sock"))).isNotEmpty();
  }

  @Test
  void failsWhenTheDataFolderIsAFileAndNamesIt() throws IOException {
    Files.writeString(folder.resolve("data"), "not a folder");

    assertThatThrownBy(() -> deploy(folder.resolve("data"), folder.resolve("pubsub.sock")))
        .isInstanceOf(FileSystemException.class)
        .hasMessageContaining("'" + folder.resolve("data") + "'");
  }

  @Test
  void failsWhenTheFolderOfTheSocketIsMissingAndNamesIt() {
    assertThatThrownBy(() -> deploy(folder.resolve("data"), folder.resolve("missing/pubsub.sock")))
        .isInstanceOf(SocketException.class)
        .hasMessageContaining("'" + folder.resolve("missing/pubsub.sock") + "'");
  }

  @Test
  void closesTheSocketWhenItIsUndeployed() throws TimeoutException {
    String deploymentId = deploy(folder.resolve("data"), folder.resolve("pubsub.sock"));

    vertx.undeploy(deploymentId).await(TIMEOUT);

    assertThatThrownBy(() -> status(folder.resolve("pubsub.sock"))).isInstanceOf(SocketException.class);
  }

  @Test
  void failsToCreateWithoutADataFolder() {
    assertThatThrownBy(() -> PubSubService.create(new PubSubServiceOptions().setSocket("pubsub.sock"), List.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'dataDirectory'");
  }

  @Test
  void failsToCreateWithoutASocket() {
    assertThatThrownBy(() -> PubSubService.create(new PubSubServiceOptions().setDataDirectory("data"), List.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'socket'");
  }

  @Test
  void failsToCreateWithTwoDriversOfOneName() {
    assertThatThrownBy(() -> PubSubService.create(new PubSubServiceOptions().setDataDirectory("data").setSocket(
        "pubsub.sock"), List.of(new FakeDriver(), new FakeDriver()))).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'sql'");
  }

  private String deploy(Path dataDirectory, Path socket) throws TimeoutException {
    return vertx.deployVerticle(PubSubService.create(new PubSubServiceOptions().setDataDirectory(dataDirectory
        .toString()).setSocket(socket.toString()), List.of(new FakeDriver()))).await(TIMEOUT);
  }

  private String status(Path socket) throws TimeoutException {
    ServiceClient client = new ServiceClient(vertx, socket);
    String token = client.send(PubSubServiceGrpcClient.Connect, ConnectRequest.newBuilder().setBroker("main").setSql(
        SqlDriver.newBuilder().setUrl("fake://db/events")).build(), null).getToken();
    return client.send(PubSubServiceGrpcClient.GetStatus, GetStatusRequest.getDefaultInstance(), token).getVersion();
  }
}
