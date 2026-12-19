package dev.cloudeko.pubsub.impl;

import io.vertx.core.internal.VertxBootstrap;
import io.vertx.core.spi.VertxServiceProvider;
import io.vertx.core.spi.context.storage.ContextLocal;
import io.vertx.ext.auth.User;

/**
 * Registers the context local that holds the user of a call. Vert.x loads it as a service, because a context local must
 * exist before the first Vert.x instance.
 */
public final class UserLocal implements VertxServiceProvider {

  static final ContextLocal<User> KEY = ContextLocal.registerLocal(User.class);

  @Override
  public void init(VertxBootstrap builder) {
  }
}
