package dev.cloudeko.pubsub;

import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.impl.PubSubServiceImpl;
import io.vertx.core.Deployable;
import java.util.List;

/**
 * Serves brokers' topics and subscriptions as {@code cloudeko.pubsub.v1.PubSubService}, over gRPC and HTTP/JSON on a
 * Unix domain socket. A caller connects to one broker, gets a token, and sends it in every other call. The drivers open
 * the backends.
 *
 * <p>
 * Deploying creates the data folder when it is missing, deletes any file left at the socket's path, and opens the
 * socket. Undeploying closes the socket, ends every connection and closes every backend. The service writes only the
 * files of {@code sqlite:} brokers. Every program that can open the socket can call it.
 *
 * <pre>{@code
 * vertx.deployVerticle(PubSubService.create(new PubSubServiceOptions()
 *     .setDataDirectory("/var/lib/cloudeko/pubsub")
 *     .setSocket("/var/lib/cloudeko/pubsub/pubsub.sock"), List.of(new MemoryDriver(), new SqlDriver())));
 * }</pre>
 */
public interface PubSubService extends Deployable {

  /**
   * Creates the service. Deploying it fails with a {@link io.vertx.core.file.FileSystemException} naming the data
   * folder when it cannot be created, or a {@link java.net.SocketException} naming the socket when it cannot be opened,
   * such as when its folder is missing or its path is longer than 106 bytes on Linux.
   *
   * @param options the data folder and the socket, both required
   * @param drivers the drivers, each with its own name
   * @return the service, not deployed yet
   * @throws IllegalArgumentException when an option is missing, or two drivers have the same name
   */
  static PubSubService create(PubSubServiceOptions options, List<Driver> drivers) {
    return new PubSubServiceImpl(new PubSubServiceOptions(options), drivers);
  }
}
