package dev.cloudeko.pubsub.driver;

import io.vertx.core.Future;

/**
 * An open backend of a {@link Driver}: one SQL pool, or the memory of the service. Its brokers are namespaces in it:
 * the broker {@code main} is the rows of {@code main} in a SQL database, or the maps of {@code main} in memory.
 *
 * <p>
 * The service calls a backend on its own event loop.
 */
public interface Backend {

  /**
   * Returns a broker of this backend. It returns the same broker for the same name, for as long as the backend is
   * open.
   *
   * @param name the name of the broker, such as {@code main}
   * @return the broker
   */
  Broker broker(String name);

  /**
   * Closes the backend once no connection uses it. A SQL backend closes its pool. The memory of the service keeps its
   * brokers.
   *
   * @return done once the backend is closed
   */
  Future<Void> close();
}
