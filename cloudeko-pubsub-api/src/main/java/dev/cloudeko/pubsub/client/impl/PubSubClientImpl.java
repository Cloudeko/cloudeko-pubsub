package dev.cloudeko.pubsub.client.impl;

import dev.cloudeko.pubsub.client.ConnectOptions;
import dev.cloudeko.pubsub.client.PubSubBroker;
import dev.cloudeko.pubsub.client.PubSubClient;
import dev.cloudeko.pubsub.client.PubSubClientOptions;
import dev.cloudeko.pubsub.client.PubSubException;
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
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public final class PubSubClientImpl implements PubSubClient {

  private static final long MAXIMUM_MESSAGE_BYTES = 2 * 1024 * 1024;

  private final Vertx vertx;
  private final GrpcClient client;
  private final SocketAddress address;
  private final Set<PubSubBrokerImpl> brokers = ConcurrentHashMap.newKeySet();

  public PubSubClientImpl(Vertx vertx, PubSubClientOptions options) {
    if (options.getSocket() == null) {
      throw new IllegalArgumentException("Field 'socket' is missing.");
    }
    this.vertx = vertx;
    this.client = GrpcClient.client(vertx, new GrpcClientOptions().setMaxMessageSize(MAXIMUM_MESSAGE_BYTES));
    this.address = SocketAddress.domainSocketAddress(options.getSocket());
  }

  @Override
  public Future<PubSubBroker> connect(String broker, ConnectOptions options) {
    BrokerConnection connection = new BrokerConnection(this, broker, new ConnectOptions(options));
    PubSubBrokerImpl pubSubBroker = new PubSubBrokerImpl(this, broker, connection);
    return connection.connect().compose(_ -> {
      brokers.add(pubSubBroker);
      return Future.succeededFuture(pubSubBroker);
    });
  }

  @Override
  public Future<Void> close() {
    List<Future<Void>> closures = List.copyOf(brokers).stream().map(PubSubBrokerImpl::close).toList();
    return Future.join(closures).eventually(client::close).mapEmpty();
  }

  Vertx getVertx() {
    return vertx;
  }

  void forget(PubSubBrokerImpl broker) {
    brokers.remove(broker);
  }

  <Request, Response> Future<Response> send(ServiceMethod<Response, Request> method, Request request, String token) {
    return openResponse(method, request, token).compose(this::readLast);
  }

  <Request, Response> Future<GrpcClientResponse<Request, Response>> openResponse(
      ServiceMethod<Response, Request> method, Request request, String token) {
    return client.request(address, method)
        .compose(grpcRequest -> end(grpcRequest, request, token))
        .compose(response -> response.status() == null || response.status() == GrpcStatus.OK
            ? Future.succeededFuture(response)
            : Future.failedFuture(new PubSubException(response.status(), response.statusMessage())));
  }

  private <Request, Response> Future<GrpcClientResponse<Request, Response>> end(
      GrpcClientRequest<Request, Response> grpcRequest, Request request, String token) {
    if (token != null) {
      grpcRequest.headers().set(HttpHeaders.AUTHORIZATION, new TokenCredentials(token).toHttpAuthorization());
    }
    return grpcRequest.end(request).compose(_ -> grpcRequest.response());
  }

  private <Request, Response> Future<Response> readLast(GrpcClientResponse<Request, Response> response) {
    return response.last().recover(failure -> Future.failedFuture(failure instanceof InvalidStatusException
        ? new PubSubException(response.status(), response.statusMessage())
        : failure));
  }
}
