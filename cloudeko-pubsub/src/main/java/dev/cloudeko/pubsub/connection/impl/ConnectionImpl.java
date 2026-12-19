package dev.cloudeko.pubsub.connection.impl;

import com.google.protobuf.Timestamp;
import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.auth.User;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

public final class ConnectionImpl implements Connection {

  private static final int TOKEN_BYTES = 32;
  private static final SecureRandom RANDOM = new SecureRandom();

  private final Vertx vertx;
  private final String token;
  private final ServiceBroker broker;
  private final Duration idleTimeout;
  private final List<DeliveryStream> streams = new ArrayList<>();
  private final Promise<Void> end = Promise.promise();
  private long timerId = -1;

  public ConnectionImpl(Vertx vertx, ServiceBroker broker, Duration idleTimeout) {
    byte[] tokenBytes = new byte[TOKEN_BYTES];
    RANDOM.nextBytes(tokenBytes);
    this.vertx = vertx;
    this.token = Base64.getUrlEncoder().withoutPadding().encodeToString(tokenBytes);
    this.broker = broker;
    this.idleTimeout = idleTimeout;
    startIdleTimer();
  }

  @Override
  public String getToken() {
    return token;
  }

  @Override
  public dev.cloudeko.pubsub.api.v1.Connection toProtobuf() {
    Instant expireTime = Instant.now().plus(idleTimeout);
    return dev.cloudeko.pubsub.api.v1.Connection.newBuilder()
        .setToken(token)
        .setBroker(broker.getName())
        .setExpireTime(Timestamp.newBuilder().setSeconds(expireTime.getEpochSecond()).setNanos(expireTime.getNano()))
        .build();
  }

  @Override
  public ServiceBroker getBroker() {
    return broker;
  }

  @Override
  public JsonObject principal() {
    return new JsonObject().put("broker", broker.getName());
  }

  @Override
  public JsonObject attributes() {
    return new JsonObject();
  }

  @Override
  public User merge(User other) {
    throw new UnsupportedOperationException("A connection takes nothing of another user.");
  }

  @Override
  public void startIdleTimer() {
    vertx.cancelTimer(timerId);
    timerId = streams.isEmpty() ? vertx.setTimer(idleTimeout.toMillis(), _ -> end()) : -1;
  }

  @Override
  public void holdOpen(DeliveryStream stream) {
    streams.add(stream);
    vertx.cancelTimer(timerId);
    stream.getEnd().onComplete(_ -> {
      if (streams.remove(stream) && streams.isEmpty()) {
        startIdleTimer();
      }
    });
  }

  @Override
  public Future<Void> getEnd() {
    return end.future();
  }

  @Override
  public Future<Void> end() {
    if (!end.tryComplete()) {
      return Future.succeededFuture();
    }
    vertx.cancelTimer(timerId);
    List<DeliveryStream> openStreams = List.copyOf(streams);
    streams.clear();
    openStreams.forEach(stream -> stream.fail(new StatusException(GrpcStatus.UNAUTHENTICATED,
        "The connection of the stream ended.")));
    return Future.succeededFuture();
  }
}
