package dev.cloudeko.pubsub;

import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.impl.PubSubServiceImpl;
import io.vertx.core.Deployable;
import java.util.List;

/**
 * The pub/sub service: topics and subscriptions of brokers, served as {@code cloudeko.pubsub.v1.PubSubService} over
 * gRPC and HTTP/JSON on a Unix domain socket. A caller connects to one broker of a backend, gets a token, and names it
 * in every other call. The service holds no backend of its own: its drivers open them.
 *
 * <h2><a id="lifecycle">Deploying and undeploying</a></h2>
 *
 * <p>
 * Deploying the service runs these steps in order, and stops at the first that fails:
 * <ol>
 * <li>It creates the data folder when it is missing.</li>
 * <li>It deletes a file at the path of the socket, such as the socket of a run that crashed, and opens the
 * socket.</li>
 * </ol>
 * Undeploying it closes the socket, which ends every stream, then ends every connection and closes every backend. The
 * data folder holds only the files of {@code sqlite:} brokers: the service writes nothing else. Every program that
 * can connect to the socket can call the service.
 *
 * @apiNote The command {@code cloudeko-pubsub} deploys the service with every driver, and undeploys it on
 * {@code SIGTERM}:
 *
 * <pre>{@code
 * vertx.deployVerticle(PubSubService.create(new PubSubServiceOptions()
 *     .setDataDirectory("/var/lib/cloudeko/pubsub")
 *     .setSocket("/var/lib/cloudeko/pubsub/pubsub.sock"), List.of(new MemoryDriver(), new SqlDriver())));
 * }</pre>
 */
public interface PubSubService extends Deployable {

  /**
   * Creates the pub/sub service. Deploying it fails with:
   * <ul>
   * <li>{@link io.vertx.core.file.FileSystemException} naming the data folder when it cannot be created, such as when
   * it is a file</li>
   * <li>{@link java.net.SocketException} naming the socket when its folder is missing, when its path has more than
   * 106 bytes on Linux, or when it cannot be opened</li>
   * </ul>
   *
   * @param options the options, with a data folder and a socket
   * @param drivers the drivers, each with a name of its own
   * @return the service, not deployed yet
   * @throws IllegalArgumentException when an option is missing, or when two drivers have one name, naming it
   */
  static PubSubService create(PubSubServiceOptions options, List<Driver> drivers) {
    return new PubSubServiceImpl(new PubSubServiceOptions(options), drivers);
  }
}
