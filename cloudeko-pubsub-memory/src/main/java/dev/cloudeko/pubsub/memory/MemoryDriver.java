package dev.cloudeko.pubsub.memory;

import dev.cloudeko.pubsub.driver.Backend;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.memory.impl.MemoryBackend;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.nio.file.Path;

/**
 * The driver of the field {@code memory} of a {@code Connect}: brokers that live in the memory of the service. A
 * broker keeps its subscriptions and its events for as long as the driver lives, also when no connection uses it, and
 * loses them when the service stops. Each driver has brokers of its own.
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
