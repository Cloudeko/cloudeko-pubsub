package dev.cloudeko.pubsub.broker.impl;

import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest.Action;
import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.driver.Broker;
import dev.cloudeko.pubsub.driver.Lease;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The {@link DeliveryStream} of one subscription of a broker. It leases when it is {@linkplain #wake() woken}: when
 * its handler asks for more, when a delivery it waits for is acknowledged, when an event is published to the topic of
 * its subscription, and once a second while it is open.
 */
final class DeliveryStreamImpl implements DeliveryStream {

  private static final long WAKE_INTERVAL_MILLISECONDS = 1000;
  private static final System.Logger LOGGER = System.getLogger(DeliveryStreamImpl.class.getName());

  private final Broker broker;
  private final String subscription;
  private final Promise<Void> end = Promise.promise();
  private final Map<String, Instant> deadlineByDeliveryId = new HashMap<>();
  private Handler<Delivery> handler;
  private Handler<Throwable> exceptionHandler;
  private Handler<Void> endHandler;
  private long demand = Long.MAX_VALUE;
  private boolean isLeasing;

  DeliveryStreamImpl(Vertx vertx, Broker broker, String subscription) {
    this.broker = broker;
    this.subscription = subscription;
    long timerId = vertx.setPeriodic(WAKE_INTERVAL_MILLISECONDS, _ -> wake());
    end.future().onComplete(outcome -> {
      vertx.cancelTimer(timerId);
      release(outcome);
    });
  }

  @Override
  public Future<Void> getEnd() {
    return end.future();
  }

  @Override
  public void fail(Throwable failure) {
    end.tryFail(failure);
  }

  @Override
  public void close() {
    end.tryComplete();
  }

  /**
   * Leases deliveries when the stream has room for them and its handler asked for them. Leases whose deadline passed
   * stop counting first.
   */
  void wake() {
    if (isLeasing || end.future().isComplete() || handler == null || demand == 0) {
      return;
    }
    Instant now = Instant.now();
    deadlineByDeliveryId.values().removeIf(deadline -> !deadline.isAfter(now));
    long room = Math.min(ACKNOWLEDGMENT_WINDOW - deadlineByDeliveryId.size(), demand);
    if (room > 0) {
      isLeasing = true;
      broker.lease(subscription, (int) room).onComplete(this::deliver);
    }
  }

  /**
   * Stops waiting for the acknowledgment of a delivery, which a caller acknowledged on any connection.
   *
   * @param deliveryId the id of the delivery
   */
  void forget(String deliveryId) {
    if (deadlineByDeliveryId.remove(deliveryId) != null) {
      wake();
    }
  }

  @Override
  public DeliveryStream exceptionHandler(Handler<Throwable> handler) {
    exceptionHandler = handler;
    return this;
  }

  @Override
  public DeliveryStream handler(Handler<Delivery> handler) {
    this.handler = handler;
    wake();
    return this;
  }

  @Override
  public DeliveryStream pause() {
    demand = 0;
    return this;
  }

  @Override
  public DeliveryStream resume() {
    return fetch(Long.MAX_VALUE);
  }

  @Override
  public DeliveryStream fetch(long amount) {
    demand = Long.MAX_VALUE - demand > amount ? demand + amount : Long.MAX_VALUE;
    wake();
    return this;
  }

  @Override
  public DeliveryStream endHandler(Handler<Void> handler) {
    endHandler = handler;
    return this;
  }

  private void deliver(AsyncResult<List<Lease>> leases) {
    isLeasing = false;
    if (leases.failed()) {
      fail(leases.cause());
      return;
    }
    for (Lease lease : leases.result()) {
      if (end.future().isComplete() || handler == null) {
        retry(lease.deliveryId());
        continue;
      }
      deadlineByDeliveryId.put(lease.deliveryId(), lease.deadline());
      if (demand != Long.MAX_VALUE) {
        demand--;
      }
      Delivery delivery = Delivery.newBuilder()
          .setDeliveryId(lease.deliveryId())
          .setAttempt(lease.attempt())
          .setEvent(lease.event())
          .build();
      handler.handle(delivery);
    }
    if (!leases.result().isEmpty()) {
      wake();
    }
  }

  private void release(AsyncResult<Void> outcome) {
    deadlineByDeliveryId.keySet().forEach(this::retry);
    deadlineByDeliveryId.clear();
    if (outcome.failed() && exceptionHandler != null) {
      exceptionHandler.handle(outcome.cause());
    } else if (outcome.succeeded() && endHandler != null) {
      endHandler.handle(null);
    }
  }

  private void retry(String deliveryId) {
    String message = "Delivery '" + deliveryId + "' of subscription '" + subscription
        + "' stays leased until its deadline.";
    broker.acknowledge(subscription, deliveryId, Action.RETRY)
        .onFailure(failure -> LOGGER.log(System.Logger.Level.DEBUG, message, failure));
  }
}
