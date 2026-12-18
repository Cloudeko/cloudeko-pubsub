package dev.cloudeko.pubsub.connection.internal;

import dev.cloudeko.pubsub.connection.impl.BackendReferenceImpl;
import dev.cloudeko.pubsub.driver.Backend;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.time.Duration;

/**
 * A backend of a driver while connections use it. Every connection whose specification has the same
 * {@linkplain dev.cloudeko.pubsub.driver.BackendSpecification#toKey() key} shares one. The first of them starts to
 * open it, and it closes when the last of them ends. The password of a specification stays only in the backend that
 * uses it.
 *
 * <p>
 * Every method is called on the event loop of the service.
 */
public interface BackendReference {

  /**
   * Creates the reference to a backend that a driver starts to open, with no connection.
   *
   * @param vertx the Vert.x instance of the service
   * @param backend the backend once it is open, or the failure that keeps it closed
   * @return the reference
   */
  static BackendReference create(Vertx vertx, Future<Backend> backend) {
    return new BackendReferenceImpl(vertx, backend);
  }

  /**
   * Connects to a broker of the backend once it is open. It fails with the
   * {@link io.vertx.grpc.server.StatusException} of the driver, {@code UNAVAILABLE} or {@code PERMISSION_DENIED},
   * when the backend cannot open. A backend that fails to open has no connection, so it ends.
   *
   * @param broker the name of the broker, valid
   * @param idleTimeout how long the connection lives without a call or an open stream
   * @return the connection, or a failure as listed above
   */
  Future<Connection> connect(String broker, Duration idleTimeout);

  /**
   * Finds the live connection of a token.
   *
   * @param token the token
   * @return the connection, or {@code null} when no live connection of the backend has the token
   */
  Connection findConnection(String token);

  /**
   * @return how many live connections use the backend
   */
  int getConnectionCount();

  /**
   * Ends every connection of the backend, which closes it.
   *
   * @return done once the backend is closed
   */
  Future<Void> close();

  /**
   * @return {@code true} when the backend is open
   */
  boolean isOpen();

  /**
   * @return a future that completes when no connection uses the backend anymore, before the backend closes
   */
  Future<Void> getEnd();
}
