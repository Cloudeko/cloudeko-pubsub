package dev.cloudeko.pubsub.broker.internal;

import dev.cloudeko.pubsub.api.v1.Delivery;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.streams.ReadStream;

/**
 * One open stream of the deliveries of a subscription, which one {@code StreamEvents} call reads. It leases due
 * deliveries from its broker, and has at most {@value #ACKNOWLEDGMENT_WINDOW} deliveries whose acknowledgment it waits
 * for. A delivery stops counting once it is acknowledged or its lease ends. The stream starts when a handler is set,
 * and leases only as many deliveries as the handler asked for.
 *
 * <p>
 * The stream ends when its caller {@linkplain #close() closes} it, or with a failure: its subscription is deleted, or
 * its connection ends. When it ends, every delivery it waits for counts as {@code RETRY}, and its end handler or its
 * exception handler runs.
 *
 * <p>
 * Every method is called on the event loop of the service.
 */
public interface DeliveryStream extends ReadStream<Delivery> {

  /**
   * The most deliveries that a stream waits for at the same time = {@value}
   */
  int ACKNOWLEDGMENT_WINDOW = 10;

  /**
   * @return a future that completes when the stream ends, or fails with the failure that ended it
   */
  Future<Void> getEnd();

  /**
   * Ends the stream with a failure, such as {@code UNAUTHENTICATED} when its connection ends. A stream that ended stays
   * as it is.
   *
   * @param failure the failure
   */
  void fail(Throwable failure);

  /**
   * Ends the stream, such as when its caller cancels the call. A stream that ended stays as it is.
   */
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
