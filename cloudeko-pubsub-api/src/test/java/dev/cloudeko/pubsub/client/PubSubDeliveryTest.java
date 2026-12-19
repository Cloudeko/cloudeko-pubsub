package dev.cloudeko.pubsub.client;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PubSubDeliveryTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  @TempDir
  private Path folder;

  private Vertx vertx;
  private FakeService service;
  private PubSubClient client;
  private PubSubBroker broker;

  @BeforeEach
  void connect() throws TimeoutException {
    vertx = Vertx.vertx();
    service = new FakeService(vertx);
    String socket = folder.resolve("pubsub.sock").toString();
    service.listen(socket).await(TIMEOUT);
    client = PubSubClient.create(vertx, new PubSubClientOptions().setSocket(socket));
    broker = client.connect("main", new ConnectOptions().setDriver(BrokerDriver.MEMORY)).await(TIMEOUT);
  }

  @AfterEach
  void closeVertx() throws TimeoutException {
    client.close().await(TIMEOUT);
    vertx.close().await(TIMEOUT);
  }

  @Test
  void readsBackEveryFieldOfAnEventItSent() throws TimeoutException {
    PubSubEvent event = new PubSubEvent().setId("order-1").setSource("/orders").setType("com.example.order.created")
        .setSubject("order 1").setTime(Instant.parse("2026-12-18T10:00:00.123Z")).setDataContentType("text/plain")
        .setData(Buffer.buffer("first")).addAttribute("tenant", "acme");
    broker.publish("orders", event).await(TIMEOUT);
    service.setPulledEvent(service.getPublishedEvent().await(TIMEOUT));

    PubSubDelivery delivery = pull();

    assertThat(delivery.getAttempt()).isEqualTo(1);
    assertThat(delivery.getEvent().toJson()).isEqualTo(event.toJson());
  }

  @Test
  void readsEveryKindOfAttributeAsText() throws TimeoutException {
    service.setPulledEvent(Event.newBuilder().setType("t").putAllAttributes(Map.of(
        "flag", AttributeValue.newBuilder().setCeBoolean(true).build(),
        "count", AttributeValue.newBuilder().setCeInteger(42).build(),
        "bytes", AttributeValue.newBuilder().setCeBytes(ByteString.copyFromUtf8("hi")).build(),
        "link", AttributeValue.newBuilder().setCeUri("https://example.com/a").build(),
        "ref", AttributeValue.newBuilder().setCeUriRef("/a").build(),
        "seen", AttributeValue.newBuilder().setCeTimestamp(Timestamp.newBuilder().setSeconds(5)).build(),
        "empty", AttributeValue.getDefaultInstance())).build());

    PubSubEvent event = pull().getEvent();

    assertThat(event.getAttributes()).containsOnly(Map.entry("flag", "true"), Map.entry("count", "42"),
        Map.entry("bytes", "aGk="), Map.entry("link", "https://example.com/a"), Map.entry("ref", "/a"),
        Map.entry("seen", "1970-01-01T00:00:05Z"), Map.entry("empty", ""));
  }

  @Test
  void readsTextDataAsItsBytes() throws TimeoutException {
    service.setPulledEvent(Event.newBuilder().setType("t").setTextData("first").build());

    assertThat(pull().getEvent().getData()).isEqualTo(Buffer.buffer("first"));
  }

  @Test
  void readsProtobufDataAsTheBytesOfItsAny() throws TimeoutException {
    Any data = Any.newBuilder().setTypeUrl("type.googleapis.com/x").setValue(ByteString.copyFromUtf8("v")).build();
    service.setPulledEvent(Event.newBuilder().setType("t").setProtoData(data).build());

    assertThat(pull().getEvent().getData()).isEqualTo(Buffer.buffer(data.toByteArray()));
  }

  @Test
  void readsAnEventWithoutDataAsNoData() throws TimeoutException {
    service.setPulledEvent(Event.newBuilder().setType("t").build());

    PubSubEvent event = pull().getEvent();

    assertThat(event.getData()).isNull();
    assertThat(event.getId()).isNull();
    assertThat(event.getSource()).isNull();
  }

  @Test
  void readsATimeSentAsText() throws TimeoutException {
    service.setPulledEvent(Event.newBuilder().setType("t").putAttributes("time", AttributeValue.newBuilder()
        .setCeString("2026-12-18T10:00:00Z").build()).build());

    assertThat(pull().getEvent().getTime()).isEqualTo(Instant.parse("2026-12-18T10:00:00Z"));
  }

  private PubSubDelivery pull() throws TimeoutException {
    PubSubSubscription subscription = broker.subscription(new SubscriptionOptions().setName("billing").setTopic(
        "orders")).await(TIMEOUT);
    Promise<PubSubDelivery> delivery = Promise.promise();
    subscription.handler(delivery::tryComplete);
    return delivery.future().await(TIMEOUT);
  }
}
