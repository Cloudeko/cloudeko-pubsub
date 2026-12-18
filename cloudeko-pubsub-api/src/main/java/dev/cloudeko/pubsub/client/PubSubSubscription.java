package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.Fluent;
import io.vertx.codegen.annotations.VertxGen;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.streams.ReadStream;

/**
 * The events of a subscription, read from one stream, which starts when a handler is set and ends with
 * {@link #close()}. Two of them for one name share its events: each delivery goes to one of them. When the stream
 * ends because the connection ended or the service restarted, it connects again and opens a new stream, waiting 1 s,
 * then doubling up to 30 s, until it can. It ends with an exception when the subscription is deleted, or when the
 * service refuses the connection.
 */
@VertxGen
public interface PubSubSubscription extends ReadStream<PubSubDelivery> {

  /**
   * Closes the stream. The deliveries that it did not acknowledge count as retries.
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
