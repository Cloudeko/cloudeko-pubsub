package dev.cloudeko.pubsub.impl;

import io.vertx.core.internal.VertxBootstrap;
import io.vertx.core.spi.VertxServiceProvider;
import io.vertx.core.spi.context.storage.ContextLocal;
import io.vertx.ext.auth.User;

/**
 * Registers the context local that holds the user of a call: the {@link User} that the
 * {@link AuthenticationHandler} puts in the context of the request, which the method of the call reads. Each request
 * has a context of its own, so the user of one call is never the user of another. A context local is registered
 * before the first Vert.x instance is created, so Vert.x loads this provider as a service.
 */
public final class UserLocal implements VertxServiceProvider {

  /**
   * The user of the call of a context.
   */
  static final ContextLocal<User> KEY = ContextLocal.registerLocal(User.class);

  @Override
  public void init(VertxBootstrap builder) {
  }
}
