package dev.cloudeko.pubsub.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.cloudeko.pubsub.PubSubService;
import dev.cloudeko.pubsub.PubSubServiceOptions;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.DisconnectRequest;
import dev.cloudeko.pubsub.api.v1.GetStatusRequest;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcClient;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.tests.FakeDriver;
import dev.cloudeko.pubsub.tests.HttpServiceClient;
import dev.cloudeko.pubsub.tests.HttpServiceClient.JsonResponse;
import dev.cloudeko.pubsub.tests.ServiceClient;
import dev.cloudeko.pubsub.tests.ServiceFailure;
import dev.cloudeko.pubsub.tests.VertxTest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.auth.authentication.TokenCredentials;
import io.vertx.grpc.common.GrpcStatus;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PubSubServiceAuthenticationTest extends VertxTest {

  private static final String UNKNOWN_TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

  @TempDir
  private Path folder;

  private ServiceClient client;
  private HttpServiceClient httpClient;

  @BeforeEach
  void deploy() throws TimeoutException {
    vertx.deployVerticle(PubSubService.create(new PubSubServiceOptions().setDataDirectory(folder.resolve("data")
        .toString()).setSocket(folder.resolve("pubsub.sock").toString()), List.of(new FakeDriver()))).await(TIMEOUT);
    client = new ServiceClient(vertx, folder.resolve("pubsub.sock"));
    httpClient = new HttpServiceClient(vertx, folder.resolve("pubsub.sock"));
  }

  @Test
  void connectsWithoutATokenOverGrpc() throws TimeoutException {
    String token = connect(10);

    assertThat(token).isNotEmpty();
    assertThat(status(bearer(token))).isEqualTo(1);
  }

  @Test
  void connectsWithoutATokenOverHttp() throws TimeoutException {
    JsonResponse response = httpConnect(10);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(httpStatus(bearer(response.body().getString("token"))).statusCode()).isEqualTo(200);
  }

  @Test
  void failsACallWithoutATokenOverGrpc() {
    assertUnauthenticated(null);
  }

  @Test
  void failsACallWithoutATokenOverHttp() throws TimeoutException {
    assertHttpUnauthenticated(null);
  }

  @ParameterizedTest
  @ValueSource(strings = { "Bearer", "Bearer ", "Bearertoken", "Basic YW5uZTpodW50ZXIy", "Token abc", "" })
  void failsACallWithAMalformedHeaderOverGrpc(String authorization) throws TimeoutException {
    connect(10);

    assertUnauthenticated(authorization);
  }

  @ParameterizedTest
  @ValueSource(strings = { "Bearer", "Bearer ", "Bearertoken", "Basic YW5uZTpodW50ZXIy", "Token abc", "" })
  void failsACallWithAMalformedHeaderOverHttp(String authorization) throws TimeoutException {
    httpConnect(10);

    assertHttpUnauthenticated(authorization);
  }

  @Test
  void takesTheSchemeInLowerCaseOverGrpc() throws TimeoutException {
    String token = connect(10);

    assertThat(status("bearer " + token)).isEqualTo(1);
  }

  @Test
  void takesTheSchemeInLowerCaseOverHttp() throws TimeoutException {
    String token = httpConnect(10).body().getString("token");

    assertThat(httpStatus("bearer " + token).statusCode()).isEqualTo(200);
  }

  @Test
  void failsACallWithATokenOfNoConnectionOverGrpc() throws TimeoutException {
    connect(10);

    assertUnauthenticated(bearer(UNKNOWN_TOKEN));
  }

  @Test
  void failsACallWithATokenOfNoConnectionOverHttp() throws TimeoutException {
    httpConnect(10);

    assertHttpUnauthenticated(bearer(UNKNOWN_TOKEN));
  }

  @Test
  void failsACallAfterTheConnectionDisconnectsOverGrpc() throws TimeoutException {
    String token = connect(10);

    client.send(PubSubServiceGrpcClient.Disconnect, DisconnectRequest.getDefaultInstance(), token);

    assertUnauthenticated(bearer(token));
  }

  @Test
  void failsACallAfterTheConnectionDisconnectsOverHttp() throws TimeoutException {
    String token = httpConnect(10).body().getString("token");

    JsonResponse disconnection = httpClient.send(HttpMethod.POST, "/v1/connections:disconnect", bearer(token),
        new JsonObject());

    assertThat(disconnection.statusCode()).isEqualTo(200);
    assertThat(disconnection.body()).isEqualTo(new JsonObject());
    assertHttpUnauthenticated(bearer(token));
  }

  @Test
  void failsACallAfterTheIdleTimeoutOverGrpcAndHttp() throws TimeoutException, InterruptedException {
    String grpcToken = connect(10);
    String httpToken = httpConnect(10).body().getString("token");

    Thread.sleep(11_000);

    assertUnauthenticated(bearer(grpcToken));
    assertHttpUnauthenticated(bearer(httpToken));
  }

  @Test
  void neverShowsTheTokenInARefusal() throws TimeoutException {
    connect(10);

    assertThatThrownBy(() -> status(bearer(UNKNOWN_TOKEN))).isInstanceOfSatisfying(ServiceFailure.class,
        failure -> assertThat(failure.getMessage()).doesNotContain(UNKNOWN_TOKEN));
    assertThat(httpStatus(bearer(UNKNOWN_TOKEN)).body().encode()).doesNotContain(UNKNOWN_TOKEN);
  }

  private String connect(long idleSeconds) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.Connect, ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver
        .newBuilder().setUrl("fake://db/events")).setIdleTimeout(com.google.protobuf.Duration.newBuilder().setSeconds(
            idleSeconds))
        .build(), null).getToken();
  }

  private JsonResponse httpConnect(long idleSeconds) throws TimeoutException {
    return httpClient.send(HttpMethod.POST, "/v1/connections", null, new JsonObject().put("broker", "main").put("sql",
        new JsonObject().put("url", "fake://db/events")).put("idleTimeout", idleSeconds + "s"));
  }

  private int status(String authorization) throws TimeoutException {
    return client.sendWithAuthorization(PubSubServiceGrpcClient.GetStatus, GetStatusRequest.getDefaultInstance(),
        authorization).getConnectionCount();
  }

  private JsonResponse httpStatus(String authorization) throws TimeoutException {
    return httpClient.send(HttpMethod.GET, "/v1/status", authorization, null);
  }

  private String bearer(String token) {
    return new TokenCredentials(token).toHttpAuthorization();
  }

  private void assertUnauthenticated(String authorization) {
    assertThatThrownBy(() -> status(authorization)).isInstanceOfSatisfying(ServiceFailure.class, failure -> assertThat(
        failure.getStatus()).isEqualTo(GrpcStatus.UNAUTHENTICATED));
  }

  private void assertHttpUnauthenticated(String authorization) throws TimeoutException {
    JsonResponse response = httpStatus(authorization);

    assertThat(response.statusCode()).isEqualTo(401);
    assertThat(response.body().getInteger("code")).isEqualTo(16);
    assertThat(response.body().getString("message")).isNotEmpty();
  }
}
