package dev.cloudeko.pubsub.memory;

import dev.cloudeko.pubsub.driver.Backend;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.memory.impl.MemoryBackend;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.nio.file.Path;

/**
 * Keeps brokers in the service's memory, for {@code Connect} with the field {@code memory}. A broker keeps its
 * subscriptions and events while the driver lives, also with no connection, and loses them when the service stops. Each
 * driver has its own brokers.
 */
public final class MemoryDriver implements Driver {

  private final MemoryBackend backend = new MemoryBackend();

  @Override
  public String getName() {
    return "memory";
  }

  @Override
  public BackendSpecification normalize(BackendSpecification specification, Path dataDirectory) {
    return specification;
  }

  @Override
  public Future<Backend> connect(Vertx vertx, BackendSpecification specification) {
    return Future.succeededFuture(backend);
  }
}
