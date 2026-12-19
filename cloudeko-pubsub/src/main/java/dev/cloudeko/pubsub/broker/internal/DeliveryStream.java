package dev.cloudeko.pubsub.broker.internal;

import dev.cloudeko.pubsub.api.v1.Delivery;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.streams.ReadStream;

/**
 * One {@code Pull} call's stream of a subscription's deliveries. It waits for at most {@value #ACKNOWLEDGMENT_WINDOW}
 * acknowledgments at a time, and leases only what its handler asked for. When it ends, it sends again every delivery it
 * still waits for.
 */
public interface DeliveryStream extends ReadStream<Delivery> {

  int ACKNOWLEDGMENT_WINDOW = 10;

  Future<Void> getEnd();

  void fail(Throwable failure);

  void close();

  @Override
  DeliveryStream exceptionHandler(Handler<Throwable> handler);

  @Override
  DeliveryStream handler(Handler<Delivery> handler);

  @Override
  DeliveryStream pause();

  @Override
  DeliveryStream resume();

  @Override
  DeliveryStream fetch(long amount);

  @Override
  DeliveryStream endHandler(Handler<Void> handler);
}
