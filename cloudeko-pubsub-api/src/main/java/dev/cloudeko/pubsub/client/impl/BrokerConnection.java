package dev.cloudeko.pubsub.client.impl;

import com.google.protobuf.Duration;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.Connection;
import dev.cloudeko.pubsub.api.v1.MemoryDriver;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcClient;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.client.BrokerDriver;
import dev.cloudeko.pubsub.client.ConnectOptions;
import dev.cloudeko.pubsub.client.PubSubException;
import io.vertx.core.Future;
import io.vertx.grpc.common.GrpcStatus;
import java.util.function.Function;

/**
 * Holds a broker's token. A call that fails with {@code UNAUTHENTICATED} connects again, once for all calls that used
 * the same token, and is sent again.
 */
final class BrokerConnection {

  private final PubSubClientImpl client;
  private final String broker;
  private final ConnectOptions options;
  private Future<String> token;
  private boolean isClosed;

  BrokerConnection(PubSubClientImpl client, String broker, ConnectOptions options) {
    this.client = client;
    this.broker = broker;
    this.options = options;
  }

  synchronized Future<Void> connect() {
    ConnectRequest request;
    try {
      request = toConnectRequest();
    } catch (IllegalArgumentException failure) {
      token = Future.failedFuture(failure);
      return token.mapEmpty();
    }
    token = client.send(PubSubServiceGrpcClient.Connect, request, null).map(Connection::getToken);
    return token.mapEmpty();
  }

  <Response> Future<Response> send(Function<String, Future<Response>> call) {
    Future<String> callToken;
    synchronized (this) {
      if (isClosed) {
        return Future.failedFuture(new IllegalStateException("Broker '" + broker + "' is closed."));
      }
      callToken = token.failed() ? connectAgain(token) : token;
    }
    return callToken.compose(call).recover(failure -> failure instanceof PubSubException pubSubException
        && pubSubException.getStatus() == GrpcStatus.UNAUTHENTICATED
            ? connectAgain(callToken).compose(call)
            : Future.failedFuture(failure));
  }

  synchronized Future<String> close() {
    isClosed = true;
    return token;
  }

  private synchronized Future<String> connectAgain(Future<String> staleToken) {
    if (token == staleToken) {
      connect();
    }
    return token;
  }

  private ConnectRequest toConnectRequest() {
    if (options.getDriver() == null) {
      throw new IllegalArgumentException("Field 'driver' is missing.");
    }
    ConnectRequest.Builder request = ConnectRequest.newBuilder().setBroker(broker);
    if (options.getIdleTimeout() > 0) {
      request.setIdleTimeout(Duration.newBuilder().setSeconds(options.getIdleTimeout() / 1000).setNanos((int) (options
          .getIdleTimeout() % 1000) * 1_000_000));
    }
    if (options.getDriver() == BrokerDriver.MEMORY) {
      if (options.getUrl() != null || options.getUsername() != null || options.getPassword() != null) {
        throw new IllegalArgumentException("Fields 'url', 'username' and 'password' must not be set for the driver"
            + " 'MEMORY'.");
      }
      return request.setMemory(MemoryDriver.getDefaultInstance()).build();
    }
    if (options.getUrl() == null) {
      throw new IllegalArgumentException("Field 'url' is missing.");
    }
    SqlDriver.Builder sql = SqlDriver.newBuilder().setUrl(options.getUrl());
    if (options.getUsername() != null) {
      sql.setUsername(options.getUsername());
    }
    if (options.getPassword() != null) {
      sql.setPassword(options.getPassword());
    }
    return request.setSql(sql).build();
  }
}
