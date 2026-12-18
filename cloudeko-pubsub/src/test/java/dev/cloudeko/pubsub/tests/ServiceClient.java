package dev.cloudeko.pubsub.tests;

import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcClient;
import dev.cloudeko.pubsub.api.v1.StreamEventsRequest;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.net.SocketAddress;
import io.vertx.ext.auth.authentication.TokenCredentials;
import io.vertx.grpc.client.GrpcClient;
import io.vertx.grpc.client.GrpcClientOptions;
import io.vertx.grpc.client.GrpcClientRequest;
import io.vertx.grpc.client.GrpcClientResponse;
import io.vertx.grpc.client.InvalidStatusException;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.common.ServiceMethod;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;

public final class ServiceClient {

  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  private final GrpcClient client;
  private final SocketAddress address;
  private final List<String> responses = new ArrayList<>();

  public ServiceClient(Vertx vertx, Path socket) {
    this.client = GrpcClient.client(vertx, new GrpcClientOptions().setMaxMessageSize(4 * 1024 * 1024));
    this.address = SocketAddress.domainSocketAddress(socket.toString());
  }

  public <Request, Response> Response send(ServiceMethod<Response, Request> method, Request request, String token)
      throws TimeoutException {
    return sendWithAuthorization(method, request, toAuthorization(token));
  }

  public <Request, Response> Response sendWithAuthorization(ServiceMethod<Response, Request> method, Request request,
      String authorization) throws TimeoutException {
    try {
      Response response = readLast(start(method, request, authorization));
      responses.add(response.toString());
      return response;
    } catch (ServiceFailure failure) {
      responses.add(failure.getMessage());
      throw failure;
    }
  }

  public DeliveryReader stream(String subscription, String token) throws TimeoutException {
    StreamEventsRequest request = StreamEventsRequest.newBuilder().setName(subscription).build();
    return new DeliveryReader(start(PubSubServiceGrpcClient.StreamEvents, request, toAuthorization(token)),
        responses);
  }

  public List<String> getResponses() {
    return responses;
  }

  private <Request, Response> Response readLast(GrpcClientResponse<Request, Response> response)
      throws TimeoutException {
    Future<Response> last = response.last();
    response.resume();
    try {
      return last.await(TIMEOUT);
    } catch (InvalidStatusException failure) {
      throw new ServiceFailure(response.status(), response.statusMessage());
    }
  }

  private <Request, Response> GrpcClientResponse<Request, Response> start(ServiceMethod<Response, Request> method,
      Request request, String authorization) throws TimeoutException {
    GrpcClientRequest<Request, Response> grpcRequest = client.request(address, method).await(TIMEOUT);
    if (authorization != null) {
      grpcRequest.headers().set(HttpHeaders.AUTHORIZATION, authorization);
    }
    Future<GrpcClientResponse<Request, Response>> head = grpcRequest.response()
        .onSuccess(GrpcClientResponse::pause);
    grpcRequest.end(request).await(TIMEOUT);
    GrpcClientResponse<Request, Response> response = head.await(TIMEOUT);
    if (response.status() != null && response.status() != GrpcStatus.OK) {
      throw new ServiceFailure(response.status(), response.statusMessage());
    }
    return response;
  }

  private String toAuthorization(String token) {
    return token == null ? null : new TokenCredentials(token).toHttpAuthorization();
  }
}
