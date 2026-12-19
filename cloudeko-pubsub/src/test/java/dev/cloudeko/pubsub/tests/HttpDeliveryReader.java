package dev.cloudeko.pubsub.tests;

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.core.http.HttpClientResponse;
import io.vertx.core.json.JsonObject;
import io.vertx.core.parsetools.RecordParser;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

public final class HttpDeliveryReader {

  private final BlockingQueue<JsonObject> deliveries = new LinkedBlockingQueue<>();
  private int statusCode;

  HttpDeliveryReader read(HttpClientResponse response) {
    statusCode = response.statusCode();
    response.handler(RecordParser.newDelimited("\n", line -> deliveries.add(line.toJsonObject())));
    return this;
  }

  public int getStatusCode() {
    return statusCode;
  }

  public JsonObject take() throws InterruptedException {
    JsonObject delivery = deliveries.poll(30, TimeUnit.SECONDS);
    assertThat(delivery).as("a delivery within 30 s").isNotNull();
    return delivery;
  }

  public void assertNone(Duration wait) throws InterruptedException {
    assertThat(deliveries.poll(wait.toMillis(), TimeUnit.MILLISECONDS)).isNull();
  }
}
