package dev.cloudeko.pubsub.connection.impl;

import dev.cloudeko.pubsub.broker.impl.ServiceBrokerImpl;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import dev.cloudeko.pubsub.connection.internal.BackendReference;
import dev.cloudeko.pubsub.connection.internal.Connection;
import dev.cloudeko.pubsub.driver.Backend;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public final class BackendReferenceImpl implements BackendReference {

  private static final System.Logger LOGGER = System.getLogger(BackendReferenceImpl.class.getName());

  private final Vertx vertx;
  private final Future<Backend> backend;
  private final Map<String, ServiceBroker> brokerByName = new HashMap<>();
  private final Map<String, Connection> connectionByToken = new HashMap<>();
  private final Promise<Void> end = Promise.promise();
  private Future<Void> closing = Future.succeededFuture();

  public BackendReferenceImpl(Vertx vertx, Future<Backend> backend) {
    this.vertx = vertx;
    this.backend = backend;
  }

  @Override
  public Future<Connection> connect(String broker, Duration idleTimeout) {
    return backend
        .compose(open -> add(open, broker, idleTimeout))
        .recover(failure -> closeIfIdle().transform(_ -> Future.failedFuture(failure)));
  }

  @Override
  public Optional<Connection> findConnection(String token) {
    return Optional.ofNullable(connectionByToken.get(token));
  }

  @Override
  public int getConnectionCount() {
    return connectionByToken.size();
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
    List<Future<Void>> ends = List.copyOf(connectionByToken.values()).stream().map(Connection::end).toList();
    return Future.join(ends).compose(_ -> closing);
  }

  private Future<Connection> add(Backend open, String broker, Duration idleTimeout) {
    ServiceBroker serviceBroker = brokerByName.computeIfAbsent(broker, name -> new ServiceBrokerImpl(vertx, open
        .getBroker(name)));
    Connection connection = new ConnectionImpl(vertx, serviceBroker, idleTimeout);
    connectionByToken.put(connection.getToken(), connection);
    connection.getEnd().onComplete(_ -> {
      connectionByToken.remove(connection.getToken());
      closeIfIdle();
    });
    return Future.succeededFuture(connection);
  }

  private Future<Void> closeIfIdle() {
    if (!connectionByToken.isEmpty() || !end.tryComplete()) {
      return closing;
    }
    closing = backend.compose(Backend::close, _ -> Future.succeededFuture())
        .onFailure(failure -> LOGGER.log(System.Logger.Level.WARNING, "A backend did not close.", failure));
    return closing;
  }
}
