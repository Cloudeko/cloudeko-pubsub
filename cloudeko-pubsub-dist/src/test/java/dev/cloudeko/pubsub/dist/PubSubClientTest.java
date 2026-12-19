package dev.cloudeko.pubsub.dist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.cloudeko.pubsub.PubSubService;
import dev.cloudeko.pubsub.PubSubServiceOptions;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.GetStatusRequest;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcClient;
import dev.cloudeko.pubsub.client.BrokerDriver;
import dev.cloudeko.pubsub.client.ConnectOptions;
import dev.cloudeko.pubsub.client.PubSubBroker;
import dev.cloudeko.pubsub.client.PubSubClient;
import dev.cloudeko.pubsub.client.PubSubClientOptions;
import dev.cloudeko.pubsub.client.PubSubDelivery;
import dev.cloudeko.pubsub.client.PubSubEvent;
import dev.cloudeko.pubsub.client.PubSubException;
import dev.cloudeko.pubsub.client.PubSubSubscription;
import dev.cloudeko.pubsub.client.SubscriptionOptions;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.memory.MemoryDriver;
import dev.cloudeko.pubsub.sql.SqlDriver;
import dev.cloudeko.pubsub.tests.ServiceClient;
import dev.cloudeko.pubsub.tests.VertxTest;
import io.vertx.core.buffer.Buffer;
import io.vertx.grpc.common.GrpcStatus;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PubSubClientTest extends VertxTest {

  private static final ConnectOptions MEMORY = new ConnectOptions().setDriver(BrokerDriver.MEMORY);
  private static final ConnectOptions SQLITE = new ConnectOptions().setDriver(BrokerDriver.SQL).setUrl(
      "sqlite:events.db");

  @TempDir
  private Path folder;

  private final List<Driver> drivers = List.of(new MemoryDriver(), new SqlDriver());
  private final BlockingQueue<PubSubDelivery> deliveries = new LinkedBlockingQueue<>();
  private String deploymentId;
  private PubSubClient client;

  @AfterEach
  void closeClient() throws TimeoutException {
    if (client != null) {
      client.close().await(TIMEOUT);
    }
  }

  @Test
  void publishesAnEventToASubscription() throws Exception {
    PubSubBroker broker = start(MEMORY);
    subscribe(broker, quickSubscription());
    Instant time = Instant.parse("2026-12-18T10:00:00Z");

    String id = broker.publish("orders", new PubSubEvent().setType("com.example.order.created").setSubject("order 1")
        .setTime(time).setData(Buffer.buffer("first")).addAttribute("tenant", "acme")).await(TIMEOUT);

    PubSubDelivery delivery = take();
    assertThat(broker.getName()).isEqualTo("main");
    assertThat(delivery.getAttempt()).isEqualTo(1);
    assertThat(delivery.getEvent().getId()).isEqualTo(id);
    assertThat(delivery.getEvent().getSource()).isEqualTo("/brokers/main/topics/orders");
    assertThat(delivery.getEvent().getSubject()).isEqualTo("order 1");
    assertThat(delivery.getEvent().getTime()).isEqualTo(time);
    assertThat(delivery.getEvent().getData()).isEqualTo(Buffer.buffer("first"));
    assertThat(delivery.getEvent().getAttributes()).containsEntry("tenant", "acme");
  }

  @Test
  void forgetsAnAcknowledgedDelivery() throws Exception {
    PubSubBroker broker = start(MEMORY);
    subscribe(broker, quickSubscription());
    publish(broker, "first");

    take().acknowledge().await(TIMEOUT);

    assertThat(deliveries.poll(3, TimeUnit.SECONDS)).isNull();
  }

  @Test
  void sendsADeliveryAgainForADeadlineOfZero() throws Exception {
    PubSubBroker broker = start(MEMORY);
    subscribe(broker, quickSubscription().setAcknowledgeDeadline(60_000));
    publish(broker, "first");

    take().acknowledgeWithin(0).await(TIMEOUT);

    assertThat(take().getAttempt()).isEqualTo(2);
  }

  @Test
  void extendsTheLeaseOfADelivery() throws Exception {
    PubSubBroker broker = start(MEMORY);
    subscribe(broker, quickSubscription().setAcknowledgeDeadline(2_000));
    publish(broker, "first");
    PubSubDelivery delivery = take();

    delivery.acknowledgeWithin(10_000).await(TIMEOUT);

    assertThat(deliveries.poll(3, TimeUnit.SECONDS)).isNull();
    delivery.acknowledge().await(TIMEOUT);
  }

  @Test
  void failsToAcknowledgeADeliveryWithinMoreThan600Seconds() throws Exception {
    PubSubBroker broker = start(MEMORY);
    subscribe(broker, quickSubscription().setAcknowledgeDeadline(60_000));
    publish(broker, "first");
    PubSubDelivery delivery = take();

    assertFails(() -> delivery.acknowledgeWithin(600_001).await(TIMEOUT), GrpcStatus.INVALID_ARGUMENT, "'deadline'");
  }

  @Test
  void failsToAcknowledgeADeliveryWithinANegativeTime() throws Exception {
    PubSubBroker broker = start(MEMORY);
    subscribe(broker, quickSubscription().setAcknowledgeDeadline(60_000));
    publish(broker, "first");
    PubSubDelivery delivery = take();

    assertThatThrownBy(() -> delivery.acknowledgeWithin(-1).await(TIMEOUT)).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("'deadline'");
  }

  @Test
  void failsToAcknowledgeADeliveryTwice() throws Exception {
    PubSubBroker broker = start(MEMORY);
    subscribe(broker, quickSubscription().setAcknowledgeDeadline(60_000));
    publish(broker, "first");
    PubSubDelivery delivery = take();
    delivery.acknowledge().await(TIMEOUT);

    assertFails(() -> delivery.acknowledge().await(TIMEOUT), GrpcStatus.FAILED_PRECONDITION, "is not leased");
  }

  @Test
  void failsToConnectToABrokerWithAnInvalidName() throws TimeoutException {
    start(MEMORY);

    assertFails(() -> client.connect("Main", MEMORY).await(TIMEOUT), GrpcStatus.INVALID_ARGUMENT, "'broker'");
  }

  @Test
  void failsToConnectWithoutADriver() throws TimeoutException {
    start(MEMORY);

    assertThatThrownBy(() -> client.connect("main", new ConnectOptions()).await(TIMEOUT)).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("'driver'");
  }

  @Test
  void failsToCreateASubscriptionThatExistsWithOtherSettings() throws TimeoutException {
    PubSubBroker broker = start(MEMORY);
    broker.subscription(quickSubscription()).await(TIMEOUT);

    assertFails(() -> broker.subscription(quickSubscription().setTopic("payments")).await(TIMEOUT),
        GrpcStatus.ALREADY_EXISTS, "'billing'");
  }

  @Test
  void deletesASubscription() throws TimeoutException {
    PubSubBroker broker = start(MEMORY);
    broker.subscription(quickSubscription()).await(TIMEOUT);

    assertThat(broker.deleteSubscription("billing").await(TIMEOUT)).isTrue();
    assertThat(broker.deleteSubscription("billing").await(TIMEOUT)).isFalse();
  }

  @Test
  void endsTheStreamWithNotFoundWhenItsSubscriptionIsDeleted() throws Exception {
    PubSubBroker broker = start(MEMORY);
    CompletableFuture<Throwable> failure = new CompletableFuture<>();
    subscribe(broker, quickSubscription()).exceptionHandler(failure::complete);
    publish(broker, "first");
    take();

    broker.deleteSubscription("billing").await(TIMEOUT);

    assertThat(failure.get(30, TimeUnit.SECONDS)).isInstanceOfSatisfying(PubSubException.class,
        exception -> assertThat(exception.getStatus()).isEqualTo(GrpcStatus.NOT_FOUND));
  }

  @Test
  void connectsAgainAfterTheServiceRestarts() throws Exception {
    PubSubBroker broker = start(MEMORY);
    broker.subscription(quickSubscription()).await(TIMEOUT);

    restart();

    assertThat(broker.publish("orders", new PubSubEvent().setType("com.example.order.created")).await(TIMEOUT))
        .isNotEmpty();
  }

  @Test
  void keepsReceivingAfterTheServiceRestarts() throws Exception {
    PubSubBroker broker = start(SQLITE);
    subscribe(broker, quickSubscription());
    publish(broker, "before");
    take().acknowledge().await(TIMEOUT);

    restart();
    publish(broker, "after");

    assertThat(take().getEvent().getData()).isEqualTo(Buffer.buffer("after"));
  }

  @Test
  void readsOnlyWhatItFetches() throws Exception {
    PubSubBroker broker = start(MEMORY);
    PubSubSubscription subscription = subscribe(broker, quickSubscription().setAcknowledgeDeadline(60_000));
    subscription.pause();
    publish(broker, "first");
    publish(broker, "second");

    assertThat(deliveries.poll(2, TimeUnit.SECONDS)).isNull();
    subscription.fetch(1);

    assertThat(take()).isNotNull();
    assertThat(deliveries.poll(2, TimeUnit.SECONDS)).isNull();
  }

  @Test
  void closesItsSubscriptionsAndDisconnectsWhenItCloses() throws Exception {
    PubSubBroker broker = start(MEMORY);
    CompletableFuture<Void> end = new CompletableFuture<>();
    subscribe(broker, quickSubscription()).endHandler(end::complete);

    client.close().await(TIMEOUT);
    client = null;

    end.get(30, TimeUnit.SECONDS);
    ServiceClient client = new ServiceClient(vertx, folder.resolve("pubsub.sock"));
    String token = client.send(PubSubServiceGrpcClient.Connect, ConnectRequest.newBuilder().setBroker("main").setMemory(
        dev.cloudeko.pubsub.api.v1.MemoryDriver.getDefaultInstance()).build(), null).getToken();
    assertThat(client.send(PubSubServiceGrpcClient.GetStatus, GetStatusRequest.getDefaultInstance(), token)
        .getConnectionCount()).isEqualTo(1);
  }

  @Test
  void failsEveryCallOfABrokerThatIsClosed() throws TimeoutException {
    PubSubBroker broker = start(MEMORY);

    broker.close().await(TIMEOUT);

    assertThatThrownBy(() -> publish(broker, "first")).isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("'main'");
  }

  private PubSubBroker start(ConnectOptions options) throws TimeoutException {
    deploy();
    client = PubSubClient.create(vertx, new PubSubClientOptions().setSocket(folder.resolve("pubsub.sock")
        .toString()));
    return client.connect("main", options).await(TIMEOUT);
  }

  private void deploy() throws TimeoutException {
    deploymentId = vertx.deployVerticle(PubSubService.create(new PubSubServiceOptions().setDataDirectory(folder
        .resolve("data").toString()).setSocket(folder.resolve("pubsub.sock").toString()), drivers)).await(TIMEOUT);
  }

  private void restart() throws TimeoutException {
    vertx.undeploy(deploymentId).await(TIMEOUT);
    deploy();
  }

  private SubscriptionOptions quickSubscription() {
    return new SubscriptionOptions().setName("billing").setTopic("orders").setAcknowledgeDeadline(1_000).setMinimumBackoff(0)
        .setMaximumBackoff(0);
  }

  private PubSubSubscription subscribe(PubSubBroker broker, SubscriptionOptions options) throws TimeoutException {
    return broker.subscription(options).await(TIMEOUT).handler(deliveries::add);
  }

  private void publish(PubSubBroker broker, String data) throws TimeoutException {
    broker.publish("orders", new PubSubEvent().setType("com.example.order.created").setData(Buffer.buffer(data)))
        .await(TIMEOUT);
  }

  private PubSubDelivery take() throws InterruptedException {
    PubSubDelivery delivery = deliveries.poll(30, TimeUnit.SECONDS);
    assertThat(delivery).as("a delivery within 30 s").isNotNull();
    return delivery;
  }

  private void assertFails(ThrowingCallable action, GrpcStatus status, String... messageParts) {
    assertThatThrownBy(action).isInstanceOfSatisfying(PubSubException.class, failure -> {
      assertThat(failure.getStatus()).isEqualTo(status);
      assertThat(failure.getMessage()).contains(messageParts);
    });
  }
}
