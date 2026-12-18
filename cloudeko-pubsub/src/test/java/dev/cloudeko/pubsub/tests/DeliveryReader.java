package dev.cloudeko.pubsub.tests;

import static org.assertj.core.api.Assertions.assertThat;

import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.api.v1.StreamEventsRequest;
import io.vertx.grpc.client.GrpcClientResponse;
import io.vertx.grpc.common.GrpcStatus;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class DeliveryReader {

  private final GrpcClientResponse<StreamEventsRequest, Delivery> response;
  private final BlockingQueue<Delivery> deliveries = new LinkedBlockingQueue<>();
  private final CompletableFuture<ServiceFailure> end = new CompletableFuture<>();

  DeliveryReader(GrpcClientResponse<StreamEventsRequest, Delivery> response, List<String> responses) {
    this.response = response;
    response.handler(delivery -> {
      responses.add(delivery.toString());
      deliveries.add(delivery);
    });
    response.endHandler(_ -> end.complete(new ServiceFailure(response.status(), response.statusMessage())));
    response.exceptionHandler(_ -> end.complete(new ServiceFailure(response.status() == null ? GrpcStatus.UNKNOWN
        : response.status(), response.statusMessage())));
    response.resume();
  }

  public Delivery take() throws InterruptedException {
    Delivery delivery = deliveries.poll(30, TimeUnit.SECONDS);
    assertThat(delivery).as("a delivery within 30 s").isNotNull();
    return delivery;
  }

  public List<Delivery> take(int count) throws InterruptedException {
    List<Delivery> batch = new ArrayList<>();
    for (int index = 0; index < count; index++) {
      batch.add(take());
    }
    return batch;
  }

  public Delivery poll(Duration wait) throws InterruptedException {
    return deliveries.poll(wait.toMillis(), TimeUnit.MILLISECONDS);
  }

  public void assertNone(Duration wait) throws InterruptedException {
    assertThat(deliveries.poll(wait.toMillis(), TimeUnit.MILLISECONDS)).isNull();
  }

  public ServiceFailure awaitEnd() throws InterruptedException, ExecutionException, TimeoutException {
    return end.get(30, TimeUnit.SECONDS);
  }

  public void cancel() {
    response.request().cancel();
  }
}
