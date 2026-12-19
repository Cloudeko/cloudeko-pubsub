package dev.cloudeko.pubsub.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import io.vertx.core.Vertx;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PubSubBrokerTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);
  private static final ConnectOptions MEMORY = new ConnectOptions().setDriver(BrokerDriver.MEMORY);

  @TempDir
  private Path folder;

  private Vertx vertx;
  private FakeService service;
  private PubSubClient client;

  @BeforeEach
  void startService() throws TimeoutException {
    vertx = Vertx.vertx();
    service = new FakeService(vertx);
    String socket = folder.resolve("pubsub.sock").toString();
    service.listen(socket).await(TIMEOUT);
    client = PubSubClient.create(vertx, new PubSubClientOptions().setSocket(socket));
  }

  @AfterEach
  void closeVertx() throws TimeoutException {
    client.close().await(TIMEOUT);
    vertx.close().await(TIMEOUT);
  }

  @Test
  void connectsToTheMemory() throws TimeoutException {
    client.connect("main", MEMORY).await(TIMEOUT);

    ConnectRequest request = service.getConnectRequest().await(TIMEOUT);
    assertThat(request.getBroker()).isEqualTo("main");
    assertThat(request.hasMemory()).isTrue();
    assertThat(request.hasIdleTimeout()).isFalse();
  }

  @Test
  void connectsToADatabaseWithItsCredentialsAndIdleTimeout() throws TimeoutException {
    client.connect("main", new ConnectOptions().setDriver(BrokerDriver.SQL).setUrl("postgresql://db/events")
        .setUsername("anne").setPassword("hunter2").setIdleTimeout(90_500)).await(TIMEOUT);

    ConnectRequest request = service.getConnectRequest().await(TIMEOUT);
    assertThat(request.getSql().getUrl()).isEqualTo("postgresql://db/events");
    assertThat(request.getSql().getUsername()).isEqualTo("anne");
    assertThat(request.getSql().getPassword()).isEqualTo("hunter2");
    assertThat(request.getIdleTimeout().getSeconds()).isEqualTo(90);
    assertThat(request.getIdleTimeout().getNanos()).isEqualTo(500_000_000);
  }

  @Test
  void connectsToADatabaseWithoutCredentials() throws TimeoutException {
    client.connect("main", new ConnectOptions().setDriver(BrokerDriver.SQL).setUrl("sqlite:events.db"))
        .await(TIMEOUT);

    ConnectRequest request = service.getConnectRequest().await(TIMEOUT);
    assertThat(request.getSql().getUrl()).isEqualTo("sqlite:events.db");
    assertThat(request.getSql().getUsername()).isEmpty();
    assertThat(request.getSql().getPassword()).isEmpty();
  }

  @Test
  void failsToConnectWithoutADriver() {
    assertThatThrownBy(() -> client.connect("main", new ConnectOptions()).await(TIMEOUT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Field 'driver' is missing.");
    assertThat(service.getConnectRequest().isComplete()).isFalse();
  }

  @Test
  void failsToConnectToADatabaseWithoutAUrl() {
    assertThatThrownBy(() -> client.connect("main", new ConnectOptions().setDriver(BrokerDriver.SQL)).await(TIMEOUT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Field 'url' is missing.");
  }

  @Test
  void failsToConnectToTheMemoryWithAUrl() {
    assertThatThrownBy(() -> client.connect("main", new ConnectOptions().setDriver(BrokerDriver.MEMORY).setUrl(
        "sqlite:events.db")).await(TIMEOUT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Fields 'url', 'username' and 'password' must not be set for the driver 'MEMORY'.");
  }

  @Test
  void failsToConnectToTheMemoryWithAPasswordWithoutShowingIt() {
    assertThatThrownBy(() -> client.connect("main", new ConnectOptions().setDriver(BrokerDriver.MEMORY).setPassword(
        "hunter2")).await(TIMEOUT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageNotContaining("hunter2");
  }

  @Test
  void leavesTheRulesOfASubscriptionThatAreNotSetToTheService() throws TimeoutException {
    PubSubBroker broker = client.connect("main", MEMORY).await(TIMEOUT);

    broker.subscription(new SubscriptionOptions().setName("billing").setTopic("orders")).await(TIMEOUT);

    assertThat(service.getSubscription().await(TIMEOUT)).isEqualTo(Subscription.newBuilder().setName("billing")
        .setTopic("orders").build());
  }

  @Test
  void setsEveryRuleOfASubscriptionThatIsSet() throws TimeoutException {
    PubSubBroker broker = client.connect("main", MEMORY).await(TIMEOUT);

    broker.subscription(new SubscriptionOptions().setName("billing").setTopic("orders").setAcknowledgeDeadline(1_500)
        .setMinimumBackoff(0).setDeadLetterTopic("dead").setMaximumAttempts(3)).await(TIMEOUT);

    Subscription subscription = service.getSubscription().await(TIMEOUT);
    assertThat(subscription.getAcknowledgeDeadline().getSeconds()).isEqualTo(1);
    assertThat(subscription.getAcknowledgeDeadline().getNanos()).isEqualTo(500_000_000);
    assertThat(subscription.getRetryPolicy().hasMinimumBackoff()).isTrue();
    assertThat(subscription.getRetryPolicy().getMinimumBackoff().getSeconds()).isZero();
    assertThat(subscription.getRetryPolicy().hasMaximumBackoff()).isFalse();
    assertThat(subscription.getDeadLetter().getTopic()).isEqualTo("dead");
    assertThat(subscription.getDeadLetter().getMaximumAttempts()).isEqualTo(3);
  }

  @Test
  void failsToCreateASubscriptionWithoutAName() throws TimeoutException {
    PubSubBroker broker = client.connect("main", MEMORY).await(TIMEOUT);

    assertThatThrownBy(() -> broker.subscription(new SubscriptionOptions().setTopic("orders")).await(TIMEOUT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Field 'name' is missing.");
  }

  @Test
  void failsToCreateASubscriptionWithoutATopic() throws TimeoutException {
    PubSubBroker broker = client.connect("main", MEMORY).await(TIMEOUT);

    assertThatThrownBy(() -> broker.subscription(new SubscriptionOptions().setName("billing")).await(TIMEOUT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Field 'topic' is missing.");
  }

  @Test
  void failsToCreateASubscriptionWithADeadLetterTopicAndNoMaximumAttempts() throws TimeoutException {
    PubSubBroker broker = client.connect("main", MEMORY).await(TIMEOUT);

    assertThatThrownBy(() -> broker.subscription(new SubscriptionOptions().setName("billing").setTopic("orders")
        .setDeadLetterTopic("dead")).await(TIMEOUT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Fields 'deadLetterTopic' and 'maximumAttempts' must be set both or neither.");
  }

  @Test
  void failsToCreateASubscriptionWithMaximumAttemptsAndNoDeadLetterTopic() throws TimeoutException {
    PubSubBroker broker = client.connect("main", MEMORY).await(TIMEOUT);

    assertThatThrownBy(() -> broker.subscription(new SubscriptionOptions().setName("billing").setTopic("orders")
        .setMaximumAttempts(3)).await(TIMEOUT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Fields 'deadLetterTopic' and 'maximumAttempts' must be set both or neither.");
  }

  @Test
  void sendsTheFieldsOfAnEventAsCloudEventAttributes() throws TimeoutException {
    PubSubBroker broker = client.connect("main", MEMORY).await(TIMEOUT);

    String id = broker.publish("orders", new PubSubEvent().setType("t").setSubject("s").setTime(Instant.ofEpochSecond(
        5)).setDataContentType("application/json").addAttribute("tenant", "acme")).await(TIMEOUT);

    Event event = service.getPublishedEvent().await(TIMEOUT);
    assertThat(id).isEqualTo("order-1");
    assertThat(event.getType()).isEqualTo("t");
    assertThat(event.getAttributesMap()).containsOnlyKeys("subject", "time", "datacontenttype", "tenant");
    assertThat(event.getAttributesMap().get("subject").getCeString()).isEqualTo("s");
    assertThat(event.getAttributesMap().get("time").getCeTimestamp().getSeconds()).isEqualTo(5);
    assertThat(event.getAttributesMap().get("datacontenttype").getCeString()).isEqualTo("application/json");
    assertThat(event.getAttributesMap().get("tenant").getCeString()).isEqualTo("acme");
    assertThat(event.getDataCase()).isEqualTo(Event.DataCase.DATA_NOT_SET);
  }

  @Test
  void leavesTheIdAndTheSourceOfAnEventToTheService() throws TimeoutException {
    PubSubBroker broker = client.connect("main", MEMORY).await(TIMEOUT);

    broker.publish("orders", new PubSubEvent().setType("t")).await(TIMEOUT);

    Event event = service.getPublishedEvent().await(TIMEOUT);
    assertThat(event.getId()).isEmpty();
    assertThat(event.getSource()).isEmpty();
  }
}
