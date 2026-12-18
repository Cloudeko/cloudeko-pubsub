package dev.cloudeko.pubsub.client.impl;

import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.api.v1.StreamEventsRequest;
import dev.cloudeko.pubsub.client.PubSubDelivery;
import dev.cloudeko.pubsub.client.PubSubException;
import dev.cloudeko.pubsub.client.PubSubSubscription;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.grpc.client.GrpcClientResponse;
import io.vertx.grpc.common.GrpcStatus;
import java.util.Set;

/**
 * A {@link PubSubSubscription} over one {@code StreamEvents} call at a time. When the call ends, it opens another
 * after a wait of 1 s, doubling up to 30 s, until one opens. A call that the service refuses for good, because the
 * subscription does not exist or the request is not valid, ends the stream with its exception.
 */
final class PubSubSubscriptionImpl implements PubSubSubscription {

  private static final long FIRST_WAIT_MILLISECONDS = 1000;
  private static final long MAXIMUM_WAIT_MILLISECONDS = 30_000;
  private static final Set<GrpcStatus> FINAL_STATUSES = Set.of(GrpcStatus.NOT_FOUND, GrpcStatus.INVALID_ARGUMENT,
      GrpcStatus.PERMISSION_DENIED);

  private final PubSubBrokerImpl broker;
  private final String name;
  private Handler<PubSubDelivery> handler;
  private Handler<Throwable> exceptionHandler;
  private Handler<Void> endHandler;
  private GrpcClientResponse<StreamEventsRequest, Delivery> deliveryStream;
  private long demand = Long.MAX_VALUE;
  private long waitMilliseconds = FIRST_WAIT_MILLISECONDS;
  private long timerId = -1;
  private boolean isStarting;
  private boolean isClosed;

  PubSubSubscriptionImpl(PubSubBrokerImpl broker, String name) {
    this.broker = broker;
    this.name = name;
  }

  @Override
  public synchronized PubSubSubscription handler(Handler<PubSubDelivery> handler) {
    this.handler = handler;
    if (handler != null && deliveryStream == null && timerId < 0 && !isStarting && !isClosed) {
      startStream();
    }
    return this;
  }

  @Override
  public synchronized PubSubSubscription exceptionHandler(Handler<Throwable> handler) {
    exceptionHandler = handler;
    return this;
  }

  @Override
  public synchronized PubSubSubscription endHandler(Handler<Void> handler) {
    endHandler = handler;
    return this;
  }

  @Override
  public synchronized PubSubSubscription pause() {
    demand = 0;
    if (deliveryStream != null) {
      deliveryStream.pause();
    }
    return this;
  }

  @Override
  public synchronized PubSubSubscription resume() {
    demand = Long.MAX_VALUE;
    if (deliveryStream != null) {
      deliveryStream.resume();
    }
    return this;
  }

  @Override
  public synchronized PubSubSubscription fetch(long amount) {
    demand = Long.MAX_VALUE - demand > amount ? demand + amount : Long.MAX_VALUE;
    if (deliveryStream != null) {
      deliveryStream.fetch(amount);
    }
    return this;
  }

  @Override
  public Future<Void> close() {
    Handler<Void> end;
    synchronized (this) {
      if (isClosed) {
        return Future.succeededFuture();
      }
      isClosed = true;
      broker.getVertx().cancelTimer(timerId);
      if (deliveryStream != null) {
        deliveryStream.request().cancel();
        deliveryStream = null;
      }
      end = endHandler;
    }
    broker.forget(this);
    if (end != null) {
      end.handle(null);
    }
    return Future.succeededFuture();
  }

  private void startStream() {
    isStarting = true;
    broker.streamEvents(name).onComplete(this::receive);
  }

  private synchronized void receive(AsyncResult<GrpcClientResponse<StreamEventsRequest, Delivery>> streamStart) {
    isStarting = false;
    if (streamStart.failed()) {
      end(streamStart.cause());
      return;
    }
    GrpcClientResponse<StreamEventsRequest, Delivery> stream = streamStart.result();
    if (isClosed) {
      stream.request().cancel();
      return;
    }
    deliveryStream = stream;
    waitMilliseconds = FIRST_WAIT_MILLISECONDS;
    stream.handler(delivery -> deliver(new PubSubDeliveryImpl(broker, name, delivery)));
    stream.exceptionHandler(failure -> closeStream(stream, failure));
    stream.endHandler(_ -> closeStream(stream, null));
    if (demand != Long.MAX_VALUE) {
      stream.pause();
      stream.fetch(demand);
    }
  }

  private void deliver(PubSubDelivery delivery) {
    Handler<PubSubDelivery> deliveryHandler;
    synchronized (this) {
      if (demand != Long.MAX_VALUE) {
        demand--;
      }
      deliveryHandler = handler;
    }
    if (deliveryHandler != null) {
      deliveryHandler.handle(delivery);
    }
  }

  private synchronized void closeStream(GrpcClientResponse<StreamEventsRequest, Delivery> stream, Throwable failure) {
    if (deliveryStream != stream) {
      return;
    }
    deliveryStream = null;
    boolean hasFailure = stream.status() != null && stream.status() != GrpcStatus.OK;
    end(hasFailure ? new PubSubException(stream.status(), stream.statusMessage()) : failure);
  }

  private synchronized void end(Throwable failure) {
    if (isClosed) {
      return;
    }
    if (failure instanceof PubSubException pubSubException && FINAL_STATUSES.contains(pubSubException.getStatus())) {
      isClosed = true;
      broker.forget(this);
      if (exceptionHandler != null) {
        exceptionHandler.handle(failure);
      }
      return;
    }
    timerId = broker.getVertx().setTimer(waitMilliseconds, _ -> {
      synchronized (this) {
        timerId = -1;
        if (!isClosed && handler != null) {
          startStream();
        }
      }
    });
    waitMilliseconds = Math.min(waitMilliseconds * 2, MAXIMUM_WAIT_MILLISECONDS);
  }
}
