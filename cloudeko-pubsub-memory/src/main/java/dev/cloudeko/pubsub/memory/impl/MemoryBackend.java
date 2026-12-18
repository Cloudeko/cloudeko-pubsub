package dev.cloudeko.pubsub.memory.impl;

import dev.cloudeko.pubsub.driver.Backend;
import dev.cloudeko.pubsub.driver.Broker;
import io.vertx.core.Future;
import java.util.HashMap;
import java.util.Map;

/**
 * The brokers of a {@link dev.cloudeko.pubsub.memory.MemoryDriver}, by name. Closing it keeps them.
 */
public final class MemoryBackend implements Backend {

  private final Map<String, MemoryBroker> brokerByName = new HashMap<>();

  @Override
  public Broker broker(String name) {
    return brokerByName.computeIfAbsent(name, MemoryBroker::new);
  }

  @Override
  public Future<Void> close() {
    return Future.succeededFuture();
  }
}
