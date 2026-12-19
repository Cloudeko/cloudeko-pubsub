package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.Fluent;
import io.vertx.codegen.annotations.VertxGen;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.streams.ReadStream;

/**
 * A subscription's events, read from one stream that starts when a handler is set. Two of them with the same name share
 * the events: each delivery goes to one. When the stream ends, because the connection ended or the service restarted,
 * it opens a new one after 1 s, doubling up to 30 s. It ends with an exception when the subscription is deleted or the
 * service refuses the call.
 */
@VertxGen
public interface PubSubSubscription extends ReadStream<PubSubDelivery> {

  /**
   * Closes the stream. Its deliveries that wait for an acknowledgment are sent again.
   *
   * @return done once the stream is closed
   */
  Future<Void> close();

  @Fluent
  @Override
  PubSubSubscription handler(Handler<PubSubDelivery> handler);

  @Fluent
  @Override
  PubSubSubscription exceptionHandler(Handler<Throwable> handler);

  @Fluent
  @Override
  PubSubSubscription endHandler(Handler<Void> handler);

  @Fluent
  @Override
  PubSubSubscription pause();

  @Fluent
  @Override
  PubSubSubscription resume();

  @Fluent
  @Override
  PubSubSubscription fetch(long amount);
}
