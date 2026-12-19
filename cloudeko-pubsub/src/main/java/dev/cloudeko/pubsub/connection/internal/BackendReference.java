package dev.cloudeko.pubsub.connection.internal;

import io.vertx.core.Future;
import java.time.Duration;
import java.util.Optional;

/**
 * An open backend and the connections that use it. Connections with the same specification share it, and it closes when
 * the last of them ends.
 */
public interface BackendReference {

  Future<Connection> connect(String broker, Duration idleTimeout);

  Optional<Connection> findConnection(String token);

  int getConnectionCount();

  Future<Void> close();

  boolean isOpen();

  /**
   * Returns a future that completes once no connection uses the backend, before the backend closes.
   */
  Future<Void> getEnd();
}
