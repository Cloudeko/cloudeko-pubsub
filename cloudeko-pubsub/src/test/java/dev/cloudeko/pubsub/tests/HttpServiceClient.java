package dev.cloudeko.pubsub.tests;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpClientResponse;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.SocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeoutException;

public final class HttpServiceClient {

  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  private final HttpClient client;
  private final SocketAddress address;

  public HttpServiceClient(Vertx vertx, Path socket) {
    this.client = vertx.createHttpClient();
    this.address = SocketAddress.domainSocketAddress(socket.toString());
  }

  public JsonResponse send(HttpMethod method, String path, String authorization, JsonObject body)
      throws TimeoutException {
    RequestOptions options = new RequestOptions()
        .setServer(address)
        .setHost("localhost")
        .setMethod(method)
        .setURI(path)
        .putHeader(HttpHeaders.CONTENT_TYPE, "application/json");
    if (authorization != null) {
      options.putHeader(HttpHeaders.AUTHORIZATION, authorization);
    }
    HttpClientRequest request = client.request(options).await(TIMEOUT);
    Future<HttpClientResponse> response = body == null ? request.send() : request.send(body.toBuffer());
    return response.compose(this::read).await(TIMEOUT);
  }

  public HttpDeliveryReader pull(String subscription, String authorization) throws TimeoutException {
    RequestOptions options = new RequestOptions()
        .setServer(address)
        .setHost("localhost")
        .setMethod(HttpMethod.GET)
        .setURI("/v1/subscriptions/" + subscription + ":pull")
        .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
        .putHeader(HttpHeaders.ACCEPT, "application/x-ndjson")
        .putHeader(HttpHeaders.AUTHORIZATION, authorization);
    HttpClientRequest request = client.request(options).await(TIMEOUT);
    HttpDeliveryReader reader = new HttpDeliveryReader();
    return request.send().map(reader::read).await(TIMEOUT);
  }

  private Future<JsonResponse> read(HttpClientResponse response) {
    return response.body().map(content -> new JsonResponse(response.statusCode(), content.length() == 0
        ? new JsonObject()
        : content.toJsonObject()));
  }

  public record JsonResponse(int statusCode, JsonObject body) {
  }
}
