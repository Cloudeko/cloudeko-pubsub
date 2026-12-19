package dev.cloudeko.pubsub.driver;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.nio.file.Path;

/**
 * Opens backends of one kind for the service, such as the service's memory or SQL databases. The service picks a
 * {@code Connect}'s driver by the name of the field it sets, and opens one backend for each normalized
 * {@link BackendSpecification#toKey() key}. A driver fails with a {@link io.vertx.grpc.server.StatusException}, which
 * the caller gets as it is, so its message never contains a password. The service calls a driver on its event loop, one
 * call at a time.
 */
public interface Driver {

  /**
   * Returns the driver's name, which is the field of {@code ConnectRequest.driver} it serves: {@code memory} or
   * {@code sql}.
   *
   * @return the name
   */
  String getName();

  /**
   * Returns the form that every way of writing a specification shares: a URL with the scheme and the host in lower case
   * and the default port, or a {@code sqlite:} path resolved against the data folder.
   *
   * @param specification a specification for this driver
   * @param dataDirectory the service's data folder
   * @return the normalized specification
   * @throws io.vertx.grpc.server.StatusException {@code INVALID_ARGUMENT}, naming the field, when the driver cannot
   * open the specification
   */
  BackendSpecification normalize(BackendSpecification specification, Path dataDirectory);

  /**
   * Opens a backend: a SQL pool, after the database's missing migrations, or the service's memory. It fails with
   * {@code UNAVAILABLE} when the database cannot be reached, and with {@code PERMISSION_DENIED} when it refuses the
   * credentials.
   *
   * @param vertx the service's Vert.x instance
   * @param specification a normalized specification
   * @return the open backend
   */
  Future<Backend> connect(Vertx vertx, BackendSpecification specification);
}
