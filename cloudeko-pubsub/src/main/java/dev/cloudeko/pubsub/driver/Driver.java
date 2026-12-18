package dev.cloudeko.pubsub.driver;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.nio.file.Path;

/**
 * A kind of backend that the service opens for the connections of its callers, such as the memory of the service or
 * the SQL databases. Each driver is a module of its own. The service gets its drivers from whoever creates it, and
 * picks the driver of a {@code Connect} by the {@linkplain #getName() name} of the field that the request sets.
 *
 * <h2><a id="backends">Backends</a></h2>
 *
 * <p>
 * The service opens a backend for the first connection whose specification has its {@linkplain BackendSpecification#toKey() key}, and
 * closes it when the last of those connections ends. Before it compares keys, it {@linkplain #normalize normalizes}
 * the specification, so two ways of writing one URL share one backend.
 *
 * <h2><a id="failures">Failures</a></h2>
 *
 * <p>
 * A driver fails with an {@link io.vertx.grpc.server.StatusException}, whose status and message the caller of
 * {@code Connect} gets. Its message never contains a password.
 *
 * <h2><a id="threads">Threads</a></h2>
 *
 * <p>
 * The service calls a driver on its own event loop, one call at a time.
 *
 * @see Backend
 * @see Broker
 */
public interface Driver {

  /**
   * Returns the name of the driver: the name of the field of the {@code driver} of a {@code ConnectRequest} that it
   * serves, {@code memory} or {@code sql}, which is also the {@linkplain BackendSpecification#getDriverName() driver name} of
   * the specifications it opens.
   *
   * @return the name
   */
  String getName();

  /**
   * Returns the specification in the form that every way of writing it shares: for a URL, the scheme and the host in lower
   * case and the default port filled in, and a {@code sqlite:} path resolved against the data folder. It fails with:
   * <ul>
   * <li>{@link io.vertx.grpc.server.StatusException} {@code INVALID_ARGUMENT}, naming the field, when the URL is not
   * one of the driver, such as when the driver knows no database of its scheme, or when the specification has credentials the
   * database does not take</li>
   * </ul>
   *
   * @param specification a specification of the {@linkplain #getName() name} of the driver
   * @param dataDirectory the data folder of the service
   * @return the specification, normalized
   * @throws io.vertx.grpc.server.StatusException as listed above
   */
  BackendSpecification normalize(BackendSpecification specification, Path dataDirectory);

  /**
   * Opens a backend: the pool of a SQL database, with the missing migrations of its database applied, or the memory of
   * the service. Failures are:
   * <ul>
   * <li>{@link io.vertx.grpc.server.StatusException} {@code UNAVAILABLE} when the database cannot be reached</li>
   * <li>{@link io.vertx.grpc.server.StatusException} {@code PERMISSION_DENIED} when the database refuses the
   * credentials</li>
   * </ul>
   *
   * @param vertx the Vert.x instance of the service
   * @param specification a specification that the driver {@linkplain #normalize normalized}
   * @return the backend once it is open, or a failure as listed above
   */
  Future<Backend> connect(Vertx vertx, BackendSpecification specification);
}
