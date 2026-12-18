package dev.cloudeko.pubsub.connection.impl;

import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import dev.cloudeko.pubsub.connection.internal.BackendReference;
import dev.cloudeko.pubsub.connection.internal.Connection;
import dev.cloudeko.pubsub.driver.Backend;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The {@link BackendReference} of one backend: its connections by token, and the brokers that the service serves from
 * it, by name. A connect that waits for the backend to open runs on the event loop as soon as it opens, so no
 * connection can end before it is added.
 */
public final class BackendReferenceImpl implements BackendReference {

  private static final int TOKEN_BYTES = 32;
  private static final System.Logger LOGGER = System.getLogger(BackendReferenceImpl.class.getName());

  private final Vertx vertx;
  private final Future<Backend> backend;
  private final SecureRandom random = new SecureRandom();
  private final Map<String, ServiceBroker> brokerByName = new HashMap<>();
  private final Map<String, ConnectionImpl> connections = new HashMap<>();
  private final Promise<Void> end = Promise.promise();

  public BackendReferenceImpl(Vertx vertx, Future<Backend> backend) {
    this.vertx = vertx;
    this.backend = backend;
  }

  @Override
  public Future<Connection> connect(String broker, Duration idleTimeout) {
    return backend.transform(outcome -> {
      if (outcome.failed()) {
        closeIfIdle();
        return Future.failedFuture(outcome.cause());
      }
      return Future.succeededFuture(add(outcome.result(), broker, idleTimeout));
    });
  }

  @Override
  public Connection findConnection(String token) {
    return connections.get(token);
  }

  @Override
  public int getConnectionCount() {
    return connections.size();
  }

  @Override
  public boolean isOpen() {
    return backend.succeeded() && !end.future().isComplete();
  }

  @Override
  public Future<Void> getEnd() {
    return end.future();
  }

  @Override
  public Future<Void> close() {
    List<Future<Void>> ends = List.copyOf(connections.values()).stream().map(ConnectionImpl::end).toList();
    return Future.join(ends).mapEmpty();
  }

  /**
   * Forgets a connection that ended, and closes the backend when no connection uses it or waits for it.
   *
   * @param connection the connection
   * @return done once the backend is closed, or at once when it stays open
   */
  Future<Void> remove(ConnectionImpl connection) {
    connections.remove(connection.getToken());
    return closeIfIdle();
  }

  private Connection add(Backend open, String broker, Duration idleTimeout) {
    ServiceBroker serviceBroker = brokerByName.computeIfAbsent(broker, name -> ServiceBroker.create(vertx, open
        .broker(name)));
    ConnectionImpl connection = new ConnectionImpl(vertx, createToken(), serviceBroker, idleTimeout, this);
    connections.put(connection.getToken(), connection);
    connection.startIdleTimer();
    return connection;
  }

  private Future<Void> closeIfIdle() {
    if (!connections.isEmpty() || !end.tryComplete()) {
      return Future.succeededFuture();
    }
    return backend.transform(outcome -> outcome.succeeded() ? outcome.result().close() : Future.succeededFuture())
        .onFailure(failure -> LOGGER.log(System.Logger.Level.WARNING, "A backend did not close.", failure));
  }

  private String createToken() {
    byte[] token = new byte[TOKEN_BYTES];
    random.nextBytes(token);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(token);
  }
}
