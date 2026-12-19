package dev.cloudeko.pubsub.driver;

import io.vertx.core.Future;

/**
 * A backend that a {@link Driver} opened: one SQL pool, or the service's memory. Its brokers are namespaces in it, such
 * as the rows named {@code main} in a SQL database. The service calls it on its event loop.
 */
public interface Backend {

  /**
   * Returns the broker of a name, the same one for as long as the backend is open.
   *
   * @param name the broker's name, such as {@code main}
   * @return the broker
   */
  Broker getBroker(String name);

  /**
   * Closes the backend once no connection uses it. A SQL backend closes its pool, and the service's memory keeps its
   * brokers.
   *
   * @return done once the backend is closed
   */
  Future<Void> close();
}
