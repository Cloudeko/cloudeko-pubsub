package dev.cloudeko.pubsub.tests;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.Duration;
import dev.cloudeko.pubsub.PubSubService;
import dev.cloudeko.pubsub.PubSubServiceOptions;
import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.Connection;
import dev.cloudeko.pubsub.api.v1.DeadLetter;
import dev.cloudeko.pubsub.api.v1.DeleteSubscriptionRequest;
import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.api.v1.DisconnectRequest;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.GetStatusRequest;
import dev.cloudeko.pubsub.api.v1.GetStatusResponse;
import dev.cloudeko.pubsub.api.v1.GetSubscriptionRequest;
import dev.cloudeko.pubsub.api.v1.ListSubscriptionsRequest;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcClient;
import dev.cloudeko.pubsub.api.v1.PublishRequest;
import dev.cloudeko.pubsub.api.v1.RetryPolicy;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.tests.HttpServiceClient.JsonResponse;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.auth.authentication.TokenCredentials;
import io.vertx.grpc.common.GrpcStatus;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public abstract class PubSubServiceTest extends VertxTest {

  protected static final String TOPIC = "orders";
  protected static final String PASSWORD = "Pa55-w0rd-of-the-test";

  @TempDir
  protected Path folder;

  protected ServiceClient client;

  protected HttpServiceClient httpClient;

  private String deploymentId;

  @Nested
  class Status {

    @Test
    void returnsTheVersionAndItsConnection() throws TimeoutException {
      start();
      String token = connect();

      GetStatusResponse status = status(token);

      assertThat(status.getVersion()).matches("\\d+\\.\\d+\\.\\d+(-SNAPSHOT)?");
      assertThat(status.getConnectionCount()).isEqualTo(1);
      assertThat(status.getBackendCount()).isEqualTo(1);
    }

    @Test
    void countsConnectionsThatShareOneBackend() throws TimeoutException {
      start();

      String token = connect();
      connect();

      assertThat(status(token).getConnectionCount()).isEqualTo(2);
      assertThat(status(token).getBackendCount()).isEqualTo(1);
    }

    @Test
    void stopsCountingAConnectionThatDisconnects() throws TimeoutException {
      start();
      String firstToken = connect();
      String secondToken = connect();

      disconnect(firstToken);

      assertThat(status(secondToken).getConnectionCount()).isEqualTo(1);
      assertThat(status(secondToken).getBackendCount()).isEqualTo(1);
    }
  }

  @Nested
  class Connect {

    @Test
    void answersATokenTheBrokerAndWhenTheConnectionEnds() throws TimeoutException {
      start();
      long startSeconds = System.currentTimeMillis() / 1000;

      Connection connection = connection(connectRequest().setBroker("main").setIdleTimeout(seconds(60)));

      assertThat(connection.getToken()).matches("[A-Za-z0-9_-]{43}");
      assertThat(connection.getBroker()).isEqualTo("main");
      assertThat(connection.getExpireTime().getSeconds()).isBetween(startSeconds + 59, startSeconds + 62);
    }

    @Test
    void givesEachConnectionItsOwnToken() throws TimeoutException {
      start();

      assertThat(connect()).isNotEqualTo(connect());
    }

    @Test
    void givesAConnectionFifteenMinutesWhenItHasNoIdleTimeout() throws TimeoutException {
      start();
      long startSeconds = System.currentTimeMillis() / 1000;

      Connection connection = connection(connectRequest().setBroker("main"));

      assertThat(connection.getExpireTime().getSeconds()).isBetween(startSeconds + 899, startSeconds + 902);
    }

    @ParameterizedTest
    @ValueSource(longs = { 10, 86_400 })
    void takesAnIdleTimeoutOf(long idleTimeout) throws TimeoutException {
      start();

      assertThat(connect(connectRequest().setBroker("main").setIdleTimeout(seconds(idleTimeout)))).isNotEmpty();
    }

    @ParameterizedTest
    @ValueSource(longs = { 0, 9, 86_401 })
    void failsWithAnIdleTimeoutOf(long idleTimeout) throws TimeoutException {
      start();

      assertFails(() -> connect(connectRequest().setBroker("main").setIdleTimeout(seconds(idleTimeout))),
          GrpcStatus.INVALID_ARGUMENT, "'idle_timeout'");
    }

    @ParameterizedTest
    @ValueSource(strings = { "a", "main-2", "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijk" })
    void takesTheBroker(String broker) throws TimeoutException {
      start();

      assertThat(connection(connectRequest().setBroker(broker)).getBroker()).isEqualTo(broker);
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "Main", "2main", "-main", "main_2", "main.2",
        "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijkl" })
    void failsWithTheBroker(String broker) throws TimeoutException {
      start();

      assertFails(() -> connect(connectRequest().setBroker(broker)), GrpcStatus.INVALID_ARGUMENT, "'broker'");
    }

    @Test
    void failsWithNoDriver() throws TimeoutException {
      start();

      assertFails(() -> connect(ConnectRequest.newBuilder().setBroker("main")), GrpcStatus.INVALID_ARGUMENT,
          "'driver'");
    }

    @Test
    void failsWithAUrlThatHoldsAPassword() throws TimeoutException {
      start();

      assertFails(() -> connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl(
          "postgresql://anne:hunter2@db:5432/events"))), GrpcStatus.INVALID_ARGUMENT, "'sql.url'");
      assertThat(client.getResponses()).noneMatch(response -> response.contains("hunter2"));
    }

    @Test
    void failsWithAUrlOfAnUnknownScheme() throws TimeoutException {
      start();

      assertFails(() -> connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl(
          "oracle://db:1521/events").setUsername("anne"))), GrpcStatus.INVALID_ARGUMENT);
    }

    @Test
    void failsWithAnEmptyUrl() throws TimeoutException {
      start();

      assertFails(() -> connect(ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.getDefaultInstance())),
          GrpcStatus.INVALID_ARGUMENT, "'sql.url'");
    }
  }

  @Nested
  class Tokens {

    @Test
    void failsEveryCallWithoutAToken() throws TimeoutException {
      start();

      for (ThrowingCallable call : callsWithToken(null)) {
        assertFails(call, GrpcStatus.UNAUTHENTICATED);
      }
    }

    @Test
    void failsEveryCallWithATokenOfNoConnection() throws TimeoutException {
      start();

      for (ThrowingCallable call : callsWithToken("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")) {
        assertFails(call, GrpcStatus.UNAUTHENTICATED);
      }
    }

    @Test
    void failsEveryCallAfterTheConnectionDisconnects() throws TimeoutException {
      start();
      String token = connect();

      disconnect(token);

      for (ThrowingCallable call : callsWithToken(token)) {
        assertFails(call, GrpcStatus.UNAUTHENTICATED);
      }
    }

    @Test
    void failsTheCallsOfAConnectionAfterItsIdleTimeout() throws TimeoutException, InterruptedException {
      start();
      String token = connect(connectRequest().setBroker("main").setIdleTimeout(seconds(10)));

      Thread.sleep(11_000);

      assertFails(() -> listSubscriptions(token), GrpcStatus.UNAUTHENTICATED);
    }

    @Test
    void keepsAConnectionAliveWhileItsCallsCome() throws TimeoutException, InterruptedException {
      start();
      String token = connect(connectRequest().setBroker("main").setIdleTimeout(seconds(10)));

      for (int index = 0; index < 3; index++) {
        Thread.sleep(4_000);
        listSubscriptions(token);
      }

      assertThat(listSubscriptions(token)).isEmpty();
    }

    @Test
    void keepsAConnectionAliveWhileAStreamIsOpen() throws TimeoutException, InterruptedException {
      start();
      String token = connect(connectRequest().setBroker("main").setIdleTimeout(seconds(10)));
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);

      Thread.sleep(12_000);
      publish(token, TOPIC, "first");

      assertThat(stream.take().getEvent().getTextData()).isEqualTo("first");
    }

    @Test
    void endsTheStreamsOfAConnectionThatDisconnects() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);

      disconnect(token);

      assertThat(stream.awaitEnd().getStatus()).isEqualTo(GrpcStatus.UNAUTHENTICATED);
    }

    @Test
    void findsTheSubscriptionsAndEventsOfTheBrokerOnAnotherConnection() throws Exception {
      start();
      String firstToken = connect();
      subscribe(firstToken, "billing");
      publish(firstToken, TOPIC, "waiting");
      disconnect(firstToken);

      String secondToken = connect();

      assertThat(listSubscriptions(secondToken)).extracting(Subscription::getName).containsExactly("billing");
      assertThat(client.pull("billing", secondToken).take().getEvent().getTextData()).isEqualTo("waiting");
    }

    @Test
    void keepsTheBrokersOfOneBackendApart() throws TimeoutException {
      start();
      String mainToken = connect();
      String otherToken = connect(connectRequest().setBroker("other"));

      subscribe(mainToken, "billing");

      assertThat(listSubscriptions(otherToken)).isEmpty();
    }
  }

  @Nested
  class Restart {

    @Test
    void forgetsEveryConnection() throws TimeoutException {
      start();
      String token = connect();

      restart();

      assertFails(() -> listSubscriptions(token), GrpcStatus.UNAUTHENTICATED);
    }

    @Test
    void keepsTheEventsOfABrokerAsItsDriverDoes() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      publish(token, TOPIC, "kept");

      restart();
      String newToken = connect();

      if (hasEventsAfterRestart()) {
        assertThat(client.pull("billing", newToken).take().getEvent().getTextData()).isEqualTo("kept");
      } else {
        assertThat(listSubscriptions(newToken)).isEmpty();
      }
    }

    @Test
    void endsTheOpenStreams() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);

      restart();

      assertThat(stream.awaitEnd().getStatus()).isNotEqualTo(GrpcStatus.OK);
    }
  }

  @Nested
  class Names {

    @ParameterizedTest
    @ValueSource(strings = { "a", "0", "orders.created", "orders_created", "orders-created", "orders/created",
        "Orders" })
    void takesTheTopic(String topic) throws TimeoutException {
      start();
      String token = connect();

      assertThat(publish(token, topic, "first")).isNotEmpty();
    }

    @Test
    void takesATopicOf255Characters() throws TimeoutException {
      start();
      String token = connect();

      assertThat(publish(token, "a".repeat(255), "first")).isNotEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = { "", ".orders", "_orders", "-orders", "/orders", "orders created", "orders:created",
        "orders*" })
    void failsWithTheTopic(String topic) throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> publish(token, topic, "first"), GrpcStatus.INVALID_ARGUMENT, "'topic'");
    }

    @Test
    void failsWithATopicOf256Characters() throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> publish(token, "a".repeat(256), "first"), GrpcStatus.INVALID_ARGUMENT, "'topic'");
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "-billing", "billing!" })
    void failsWithTheSubscriptionName(String name) throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> subscribe(token, name), GrpcStatus.INVALID_ARGUMENT, "'name'");
      assertFails(() -> getSubscription(token, name), GrpcStatus.INVALID_ARGUMENT, "'name'");
      assertFails(() -> deleteSubscription(token, name), GrpcStatus.INVALID_ARGUMENT, "'name'");
      assertFails(() -> client.pull(name, token), GrpcStatus.INVALID_ARGUMENT, "'name'");
    }

    @Test
    void failsEveryCallOfAnUnknownSubscriptionAndNamesIt() throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> getSubscription(token, "billing"), GrpcStatus.NOT_FOUND, "'billing'");
      assertFails(() -> deleteSubscription(token, "billing"), GrpcStatus.NOT_FOUND, "'billing'");
      assertFails(() -> client.pull("billing", token), GrpcStatus.NOT_FOUND, "'billing'");
      assertFails(() -> acknowledge(token, "billing", "a:b"), GrpcStatus.NOT_FOUND, "'billing'");
      assertFails(() -> acknowledgeWithin(token, "billing", seconds(0), "a:b"), GrpcStatus.NOT_FOUND,
          "'billing'");
    }
  }

  @Nested
  class Publish {

    @Test
    void fillsInTheIdSourceSpecVersionAndTime() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");

      String id = publish(token, TOPIC, "first");

      Event event = client.pull("billing", token).take().getEvent();
      assertThat(event.getId()).isEqualTo(id).matches("[0-9a-f-]{36}");
      assertThat(event.getSource()).isEqualTo("/brokers/main/topics/orders");
      assertThat(event.getSpecVersion()).isEqualTo("1.0");
      assertThat(event.getAttributesMap().get("time").getCeTimestamp().getSeconds()).isCloseTo(
          System.currentTimeMillis() / 1000, Offset.offset(5L));
    }

    @Test
    void keepsTheIdSourceAndAttributesOfTheEvent() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      Event outgoingEvent = event("first").setId("order-1").setSource("/orders").putAttributes("subject", AttributeValue
          .newBuilder().setCeString("order 1").build()).build();

      String id = client.send(PubSubServiceGrpcClient.Publish, PublishRequest.newBuilder().setTopic(TOPIC).setEvent(
          outgoingEvent).build(), token).getEventId();

      Event event = client.pull("billing", token).take().getEvent();
      assertThat(id).isEqualTo("order-1");
      assertThat(event.getSource()).isEqualTo("/orders");
      assertThat(event.getAttributesMap().get("subject").getCeString()).isEqualTo("order 1");
      assertThat(event.getTextData()).isEqualTo("first");
    }

    @Test
    void givesTheEventToEverySubscriptionOfTheTopic() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      subscribe(token, "shipping");
      subscribe(token, Subscription.newBuilder().setName("audit").setTopic("payments"));

      publish(token, TOPIC, "first");

      assertThat(client.pull("billing", token).take().getEvent().getTextData()).isEqualTo("first");
      assertThat(client.pull("shipping", token).take().getEvent().getTextData()).isEqualTo("first");
      client.pull("audit", token).assertNone(java.time.Duration.ofSeconds(2));
    }

    @Test
    void takesAnEventOfATopicWithNoSubscriptionAndKeepsNothing() throws Exception {
      start();
      String token = connect();

      assertThat(publish(token, TOPIC, "lost")).isNotEmpty();
      subscribe(token, "billing");

      client.pull("billing", token).assertNone(java.time.Duration.ofSeconds(2));
    }

    @Test
    void takesAnEventOf1MiB() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");
      Event.Builder event = event("");
      int overhead = event.build().getSerializedSize() + 4;

      String id = client.send(PubSubServiceGrpcClient.Publish, PublishRequest.newBuilder().setTopic(TOPIC).setEvent(
          event.setTextData("x".repeat((1 << 20) - overhead - 16))).build(), token).getEventId();

      assertThat(id).isNotEmpty();
    }

    @Test
    void failsWithAnEventOfMoreThan1MiB() throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> client.send(PubSubServiceGrpcClient.Publish, PublishRequest.newBuilder().setTopic(TOPIC)
          .setEvent(event("x".repeat((1 << 20) + 1))).build(), token), GrpcStatus.INVALID_ARGUMENT, "'event'");
    }

    @Test
    void failsWithNoEvent() throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> client.send(PubSubServiceGrpcClient.Publish, PublishRequest.newBuilder().setTopic(TOPIC)
          .build(), token), GrpcStatus.INVALID_ARGUMENT, "'event'");
    }

    @Test
    void failsWithAnEventWithoutAType() throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> client.send(PubSubServiceGrpcClient.Publish, PublishRequest.newBuilder().setTopic(TOPIC)
          .setEvent(Event.newBuilder().setTextData("first")).build(), token), GrpcStatus.INVALID_ARGUMENT,
          "'event.type'");
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "Subject", "order_id", "abcdefghijklmnopqrstu", "id", "source", "specversion", "type",
        "data" })
    void failsWithTheAttribute(String name) throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> client.send(PubSubServiceGrpcClient.Publish, PublishRequest.newBuilder().setTopic(TOPIC)
          .setEvent(event("first").putAttributes(name, AttributeValue.newBuilder().setCeString("x").build()))
          .build(), token), GrpcStatus.INVALID_ARGUMENT, "'" + name + "'", "'event.attributes'");
    }
  }

  @Nested
  class Subscriptions {

    @Test
    void fillsInTheDefaults() throws TimeoutException {
      start();
      String token = connect();

      Subscription subscription = subscribe(token, "billing");

      assertThat(subscription.getAcknowledgeDeadline().getSeconds()).isEqualTo(60);
      assertThat(subscription.getRetryPolicy().getMinimumBackoff().getSeconds()).isEqualTo(10);
      assertThat(subscription.getRetryPolicy().getMaximumBackoff().getSeconds()).isEqualTo(600);
      assertThat(subscription.hasDeadLetter()).isFalse();
      assertThat(getSubscription(token, "billing")).isEqualTo(subscription);
    }

    @Test
    void answersASubscriptionThatExistsWithTheSameSettings() throws TimeoutException {
      start();
      String token = connect();
      Subscription firstSubscription = subscribe(token, deadLetterSubscription("billing", 5));

      Subscription secondSubscription = subscribe(token, deadLetterSubscription("billing", 5));

      assertThat(secondSubscription).isEqualTo(firstSubscription);
    }

    @Test
    void failsWithASubscriptionThatExistsWithOtherSettings() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      assertFails(() -> subscribe(token, Subscription.newBuilder().setName("billing").setTopic("payments")),
          GrpcStatus.ALREADY_EXISTS, "'billing'");
      assertFails(() -> subscribe(token, quickSubscription("billing")), GrpcStatus.ALREADY_EXISTS, "'billing'");
    }

    @Test
    void listsTheSubscriptionsByName() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "shipping");
      subscribe(token, "billing");

      assertThat(listSubscriptions(token)).extracting(Subscription::getName).containsExactly("billing", "shipping");
    }

    @Test
    void getsASubscriptionOverHttpBesideTheRoutesWithAVerb() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      JsonResponse subscription = httpClient.send(HttpMethod.GET, "/v1/subscriptions/billing", new TokenCredentials(
          token).toHttpAuthorization(), null);

      assertThat(subscription.statusCode()).isEqualTo(200);
      assertThat(subscription.body().getString("name")).isEqualTo("billing");
    }

    @Test
    void deletesASubscriptionOverHttpAndAnswersAnEmptyObject() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      JsonResponse deletion = httpClient.send(HttpMethod.DELETE, "/v1/subscriptions/billing", new TokenCredentials(
          token).toHttpAuthorization(), null);

      assertThat(deletion.statusCode()).isEqualTo(200);
      assertThat(deletion.body()).isEqualTo(new JsonObject());
      assertThat(listSubscriptions(token)).isEmpty();
    }

    @Test
    void deletesASubscriptionAndItsEvents() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      publish(token, TOPIC, "dropped");

      deleteSubscription(token, "billing");

      assertThat(listSubscriptions(token)).isEmpty();
      subscribe(token, "billing");
      client.pull("billing", token).assertNone(java.time.Duration.ofSeconds(2));
    }

    @Test
    void endsTheStreamsWithNotFoundWhenTheirSubscriptionIsDeleted() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader firstStream = client.pull("billing", token);
      DeliveryReader secondStream = client.pull("billing", token);

      deleteSubscription(token, "billing");

      assertThat(firstStream.awaitEnd().getStatus()).isEqualTo(GrpcStatus.NOT_FOUND);
      assertThat(secondStream.awaitEnd().getStatus()).isEqualTo(GrpcStatus.NOT_FOUND);
    }

    @Test
    void keepsTheEventsOfTheOtherSubscriptionsWhenOneIsDeleted() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      subscribe(token, "shipping");
      publish(token, TOPIC, "kept");

      deleteSubscription(token, "billing");

      assertThat(client.pull("shipping", token).take().getEvent().getTextData()).isEqualTo("kept");
    }

    @ParameterizedTest
    @CsvSource({ "0, 'acknowledge_deadline'", "601, 'acknowledge_deadline'" })
    void failsWithAnAcknowledgeDeadlineOf(long seconds, String field) throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> subscribe(token, Subscription.newBuilder().setName("billing").setTopic(TOPIC).setAcknowledgeDeadline(
          seconds(seconds))), GrpcStatus.INVALID_ARGUMENT, field);
    }

    @ParameterizedTest
    @ValueSource(longs = { 1, 600 })
    void takesAnAcknowledgeDeadlineOf(long seconds) throws TimeoutException {
      start();
      String token = connect();

      Subscription subscription = subscribe(token, Subscription.newBuilder().setName("billing").setTopic(TOPIC)
          .setAcknowledgeDeadline(seconds(seconds)));

      assertThat(subscription.getAcknowledgeDeadline().getSeconds()).isEqualTo(seconds);
    }

    @Test
    void failsWithABackoffOutOfRange() throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> subscribe(token, Subscription.newBuilder().setName("billing").setTopic(TOPIC).setRetryPolicy(
          RetryPolicy.newBuilder().setMinimumBackoff(seconds(601)))), GrpcStatus.INVALID_ARGUMENT,
          "'retry_policy.minimum_backoff'");
      assertFails(() -> subscribe(token, Subscription.newBuilder().setName("billing").setTopic(TOPIC).setRetryPolicy(
          RetryPolicy.newBuilder().setMaximumBackoff(seconds(-1)))), GrpcStatus.INVALID_ARGUMENT,
          "'retry_policy.maximum_backoff'");
    }

    @Test
    void failsWithAMaximumBackoffShorterThanTheMinimum() throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> subscribe(token, Subscription.newBuilder().setName("billing").setTopic(TOPIC).setRetryPolicy(
          RetryPolicy.newBuilder().setMinimumBackoff(seconds(20)).setMaximumBackoff(seconds(10)))),
          GrpcStatus.INVALID_ARGUMENT, "'retry_policy.maximum_backoff'");
    }

    @Test
    void fillsInTheMaximumBackoffOfAPolicyThatSetsOnlyTheMinimum() throws TimeoutException {
      start();
      String token = connect();

      Subscription subscription = subscribe(token, Subscription.newBuilder().setName("billing").setTopic(TOPIC)
          .setRetryPolicy(RetryPolicy.newBuilder().setMinimumBackoff(seconds(1))));

      assertThat(subscription.getRetryPolicy().getMinimumBackoff().getSeconds()).isEqualTo(1);
      assertThat(subscription.getRetryPolicy().getMaximumBackoff().getSeconds()).isEqualTo(600);
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 101 })
    void failsWithMaximumAttemptsOf(int maximumAttempts) throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> subscribe(token, deadLetterSubscription("billing", maximumAttempts)), GrpcStatus.INVALID_ARGUMENT,
          "'dead_letter.maximum_attempts'");
    }

    @Test
    void failsWithADeadLetterTopicThatIsTheTopicOfTheSubscription() throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> subscribe(token, quickSubscription("billing").setDeadLetter(DeadLetter.newBuilder().setTopic(
          TOPIC).setMaximumAttempts(3))), GrpcStatus.INVALID_ARGUMENT, "'dead_letter.topic'");
    }

    @Test
    void failsWithADeadLetterWithoutATopic() throws TimeoutException {
      start();
      String token = connect();

      assertFails(() -> subscribe(token, quickSubscription("billing").setDeadLetter(DeadLetter.newBuilder()
          .setMaximumAttempts(3))), GrpcStatus.INVALID_ARGUMENT, "'dead_letter.topic'");
    }
  }

  @Nested
  class Deliveries {

    @Test
    void sendsAnEventWithItsAcknowledgeIdAndFirstAttempt() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);

      publish(token, TOPIC, "first");

      Delivery delivery = stream.take();
      assertThat(delivery.getAcknowledgeId()).isNotEmpty();
      assertThat(delivery.getAttempt()).isEqualTo(1);
      assertThat(delivery.getEvent().getTextData()).isEqualTo("first");
    }

    @Test
    void keepsTheEventsUntilAStreamOpens() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      publish(token, TOPIC, "first");
      publish(token, TOPIC, "second");

      List<Delivery> deliveries = client.pull("billing", token).take(2);

      assertThat(deliveries).extracting(delivery -> delivery.getEvent().getTextData()).containsExactlyInAnyOrder(
          "first", "second");
    }

    @Test
    void sharesTheEventsOfASubscriptionBetweenItsStreams() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader firstStream = client.pull("billing", token);
      DeliveryReader secondStream = client.pull("billing", token);

      for (int index = 0; index < 8; index++) {
        publish(token, TOPIC, "event " + index);
      }

      List<String> eventTexts = new ArrayList<>();
      long deadline = System.currentTimeMillis() + 30_000;
      while (eventTexts.size() < 8 && System.currentTimeMillis() < deadline) {
        for (DeliveryReader stream : List.of(firstStream, secondStream)) {
          Delivery delivery = stream.poll(java.time.Duration.ofMillis(100));
          if (delivery != null) {
            eventTexts.add(delivery.getEvent().getTextData());
          }
        }
      }

      assertThat(eventTexts).hasSize(8).doesNotHaveDuplicates();
      firstStream.assertNone(java.time.Duration.ofSeconds(1));
      secondStream.assertNone(java.time.Duration.ofSeconds(1));
    }

    @Test
    void holdsAtMostTenDeliveriesThatWaitForAnAcknowledgment() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      for (int index = 0; index < 12; index++) {
        publish(token, TOPIC, "event " + index);
      }
      DeliveryReader stream = client.pull("billing", token);

      List<Delivery> firstDeliveries = stream.take(10);
      stream.assertNone(java.time.Duration.ofSeconds(2));
      acknowledge(token, "billing", firstDeliveries.get(0).getAcknowledgeId());

      assertThat(stream.take().getAttempt()).isEqualTo(1);
    }

    @Test
    void sendsAgainADeliveryThatIsNotAcknowledgedWithinTheAcknowledgeDeadline() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing"));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");

      Delivery firstDelivery = stream.take();
      Delivery secondDelivery = stream.take();

      assertThat(secondDelivery.getEvent()).isEqualTo(firstDelivery.getEvent());
      assertThat(secondDelivery.getAttempt()).isEqualTo(2);
      assertThat(secondDelivery.getAcknowledgeId()).isNotEqualTo(firstDelivery.getAcknowledgeId());
    }

    @Test
    void sendsAgainTheDeliveriesOfAStreamThatClosesToAnotherStream() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader firstStream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      firstStream.take();

      firstStream.cancel();
      Delivery redelivery = client.pull("billing", token).take();

      assertThat(redelivery.getEvent().getTextData()).isEqualTo("first");
      assertThat(redelivery.getAttempt()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void endsAStreamThatItsCallerCancelsAndFreesItsDeliveries() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader firstStream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      firstStream.take();

      firstStream.cancel();
      publish(token, TOPIC, "second");
      List<Delivery> deliveries = client.pull("billing", token).take(2);

      assertThat(deliveries).extracting(delivery -> delivery.getEvent().getTextData()).containsExactlyInAnyOrder(
          "first", "second");
    }
  }

  @Nested
  class Acknowledgments {

    @Test
    void forgetsAnAcknowledgedDelivery() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");

      acknowledge(token, "billing", stream.take().getAcknowledgeId());

      stream.assertNone(java.time.Duration.ofSeconds(3));
    }

    @Test
    void forgetsEveryDeliveryOfOneCall() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      publish(token, TOPIC, "second");
      List<Delivery> deliveries = stream.take(2);

      acknowledge(token, "billing", deliveries.get(0).getAcknowledgeId(), deliveries.get(1).getAcknowledgeId());

      stream.assertNone(java.time.Duration.ofSeconds(3));
    }

    @Test
    void countsAnIdThatOneCallNamesTwiceOnce() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();

      acknowledge(token, "billing", acknowledgeId, acknowledgeId);

      stream.assertNone(java.time.Duration.ofSeconds(3));
    }

    @Test
    void failsWithAnUnknownIdAndNamesIt() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      assertFails(() -> acknowledge(token, "billing", "unknown"), GrpcStatus.FAILED_PRECONDITION, "'unknown'",
          "'billing'");
    }

    @Test
    void namesTheFirstIdThatIsNotLeased() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();

      assertThatThrownBy(() -> acknowledge(token, "billing", acknowledgeId, "first-unknown", "second-unknown"))
          .isInstanceOfSatisfying(ServiceFailure.class, failure -> assertThat(failure.getMessage()).contains(
              "'first-unknown'").doesNotContain("second-unknown").doesNotContain(acknowledgeId));
    }

    @Test
    void forgetsNoDeliveryOfACallWithAnUnknownId() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      publish(token, TOPIC, "second");
      List<Delivery> deliveries = stream.take(2);
      String firstId = deliveries.get(0).getAcknowledgeId();
      String secondId = deliveries.get(1).getAcknowledgeId();

      assertFails(() -> acknowledge(token, "billing", firstId, "unknown", secondId), GrpcStatus.FAILED_PRECONDITION,
          "'unknown'");

      acknowledge(token, "billing", firstId);
      acknowledge(token, "billing", secondId);
    }

    @Test
    void failsWithADeliveryThatIsAcknowledgedAlready() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();
      acknowledge(token, "billing", acknowledgeId);

      assertFails(() -> acknowledge(token, "billing", acknowledgeId), GrpcStatus.FAILED_PRECONDITION, acknowledgeId);
    }

    @Test
    void failsWithADeliveryAfterItsAcknowledgeDeadline() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setRetryPolicy(RetryPolicy.newBuilder().setMinimumBackoff(seconds(
          60)).setMaximumBackoff(seconds(60))));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();

      Thread.sleep(2_000);

      assertFails(() -> acknowledge(token, "billing", acknowledgeId), GrpcStatus.FAILED_PRECONDITION, acknowledgeId);
    }

    @Test
    void failsWithADeliveryThatWaitsToBeSentAgain() throws Exception {
      start();
      String token = connect();
      Duration minute = seconds(60);
      RetryPolicy.Builder backoff = RetryPolicy.newBuilder().setMinimumBackoff(minute).setMaximumBackoff(minute);
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(minute).setRetryPolicy(backoff));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      Delivery delivery = stream.take();
      acknowledgeWithin(token, "billing", seconds(0), delivery.getAcknowledgeId());
      String waitingId = ":" + delivery.getEvent().getId();

      assertFails(() -> acknowledge(token, "billing", waitingId), GrpcStatus.FAILED_PRECONDITION, waitingId);
    }

    @Test
    void acknowledgesTheDeliveriesOfTwoLeasesInOneCall() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String firstId = stream.take().getAcknowledgeId();
      publish(token, TOPIC, "second");
      String secondId = stream.take().getAcknowledgeId();

      acknowledge(token, "billing", firstId, secondId);

      assertFails(() -> acknowledge(token, "billing", firstId), GrpcStatus.FAILED_PRECONDITION, firstId);
      assertFails(() -> acknowledge(token, "billing", secondId), GrpcStatus.FAILED_PRECONDITION, secondId);
    }

    @Test
    void takesTheAcknowledgmentOfADeliveryOnAnotherConnection() throws Exception {
      start();
      String firstToken = connect();
      String secondToken = connect();
      subscribe(firstToken, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader stream = client.pull("billing", firstToken);
      publish(firstToken, TOPIC, "first");

      acknowledge(secondToken, "billing", stream.take().getAcknowledgeId());

      stream.assertNone(java.time.Duration.ofSeconds(3));
    }

    @Test
    void failsWithoutAnId() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      assertFails(() -> acknowledge(token, "billing"), GrpcStatus.INVALID_ARGUMENT, "'acknowledge_ids'");
    }

    @Test
    void failsWithAnEmptyId() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      assertFails(() -> acknowledge(token, "billing", "a:b", ""), GrpcStatus.INVALID_ARGUMENT, "'acknowledge_ids'");
    }

    @Test
    void pullsAndAcknowledgesOverHttp() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      HttpDeliveryReader stream = httpClient.pull("billing", new TokenCredentials(token).toHttpAuthorization());
      publish(token, TOPIC, "first");
      JsonObject delivery = stream.take();

      JsonResponse acknowledgment = sendOverHttp(token, "/v1/subscriptions/billing:acknowledge", new JsonObject().put(
          "acknowledgeIds", new JsonArray().add(delivery.getString("acknowledgeId"))));

      assertThat(stream.getStatusCode()).isEqualTo(200);
      assertThat(delivery.getInteger("attempt")).isEqualTo(1);
      assertThat(delivery.getJsonObject("event").getString("textData")).isEqualTo("first");
      assertThat(acknowledgment.statusCode()).isEqualTo(200);
      assertThat(acknowledgment.body()).isEqualTo(new JsonObject());
      stream.assertNone(java.time.Duration.ofSeconds(3));
    }

    @Test
    void failsOverHttpWithAnUnknownId() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      JsonResponse acknowledgment = sendOverHttp(token, "/v1/subscriptions/billing:acknowledge", new JsonObject().put(
          "acknowledgeIds", new JsonArray().add("unknown")));

      assertThat(acknowledgment.statusCode()).isEqualTo(400);
      assertThat(acknowledgment.body().getInteger("code")).isEqualTo(GrpcStatus.FAILED_PRECONDITION.code);
      assertThat(acknowledgment.body().getString("message")).contains("'unknown'");
    }
  }

  @Nested
  class Deadlines {

    @Test
    void sendsADeliveryAgainForADeadlineOfZero() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      Delivery delivery = stream.take();

      acknowledgeWithin(token, "billing", seconds(0), delivery.getAcknowledgeId());

      Delivery redelivery = stream.take();
      assertThat(redelivery.getEvent().getTextData()).isEqualTo("first");
      assertThat(redelivery.getAttempt()).isEqualTo(2);
      assertThat(redelivery.getAcknowledgeId()).isNotEqualTo(delivery.getAcknowledgeId());
    }

    @Test
    void waitsTheBackoffBeforeItSendsADeliveryAgainForADeadlineOfZero() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)).setRetryPolicy(RetryPolicy
          .newBuilder().setMinimumBackoff(seconds(3)).setMaximumBackoff(seconds(3))));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");

      acknowledgeWithin(token, "billing", seconds(0), stream.take().getAcknowledgeId());

      stream.assertNone(java.time.Duration.ofSeconds(2));
      assertThat(stream.take().getAttempt()).isEqualTo(2);
    }

    @Test
    void countsEachDeadlineOfZeroAsAnAttemptUntilTheDeadLetterTopic() throws Exception {
      start();
      String token = connect();
      subscribe(token, deadLetterSubscription("billing", 3).setAcknowledgeDeadline(seconds(60)));
      subscribe(token, Subscription.newBuilder().setName("dead-billing").setTopic("dead"));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      List<Integer> attempts = new ArrayList<>();

      for (int index = 0; index < 3; index++) {
        Delivery delivery = stream.take();
        attempts.add(delivery.getAttempt());
        acknowledgeWithin(token, "billing", seconds(0), delivery.getAcknowledgeId());
      }

      Event deadLetterEvent = client.pull("dead-billing", token).take().getEvent();
      assertThat(attempts).containsExactly(1, 2, 3);
      assertThat(deadLetterEvent.getTextData()).isEqualTo("first");
      assertThat(deadLetterEvent.getAttributesMap()).containsOnlyKeys("time", "deadlettersource");
      assertThat(deadLetterEvent.getAttributesMap().get("deadlettersource").getCeString()).isEqualTo(TOPIC);
      stream.assertNone(java.time.Duration.ofSeconds(2));
    }

    @Test
    void sendsADeliveryAgainWithoutADeadLetterTopicForEachDeadlineOfZero() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");

      for (int index = 0; index < 3; index++) {
        acknowledgeWithin(token, "billing", seconds(0), stream.take().getAcknowledgeId());
      }

      assertThat(stream.take().getAttempt()).isEqualTo(4);
    }

    @Test
    void movesADeliveryThatIsNeverAcknowledgedToTheDeadLetterTopic() throws Exception {
      start();
      String token = connect();
      subscribe(token, deadLetterSubscription("billing", 1));
      subscribe(token, Subscription.newBuilder().setName("dead-billing").setTopic("dead"));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");

      stream.take();

      Event deadLetterEvent = client.pull("dead-billing", token).take().getEvent();
      assertThat(deadLetterEvent.getAttributesMap()).containsOnlyKeys("time", "deadlettersource");
    }

    @Test
    void extendsTheLeaseOfADelivery() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(4)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();

      acknowledgeWithin(token, "billing", seconds(20), acknowledgeId);

      stream.assertNone(java.time.Duration.ofSeconds(6));
      acknowledge(token, "billing", acknowledgeId);
    }

    @Test
    void shortensTheLeaseOfADelivery() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(600)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();

      acknowledgeWithin(token, "billing", seconds(1), acknowledgeId);

      assertThat(stream.take().getAttempt()).isEqualTo(2);
      assertFails(() -> acknowledge(token, "billing", acknowledgeId), GrpcStatus.FAILED_PRECONDITION, acknowledgeId);
    }

    @Test
    void keepsTheAttemptOfADeliveryWhoseLeaseItExtends() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();

      acknowledgeWithin(token, "billing", seconds(30), acknowledgeId);
      acknowledgeWithin(token, "billing", seconds(0), acknowledgeId);

      assertThat(stream.take().getAttempt()).isEqualTo(2);
    }

    @Test
    void takesADeadlineOf600Seconds() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();

      acknowledgeWithin(token, "billing", seconds(600), acknowledgeId);

      acknowledge(token, "billing", acknowledgeId);
    }

    @ParameterizedTest
    @ValueSource(longs = { -1, 601 })
    void failsWithADeadlineOf(long deadline) throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      assertFails(() -> acknowledgeWithin(token, "billing", seconds(deadline), "a:b"),
          GrpcStatus.INVALID_ARGUMENT, "'deadline'");
    }

    @Test
    void failsWithoutAnId() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      assertFails(() -> acknowledgeWithin(token, "billing", seconds(0)), GrpcStatus.INVALID_ARGUMENT,
          "'acknowledge_ids'");
    }

    @Test
    void failsWithAnEmptyId() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      assertFails(() -> acknowledgeWithin(token, "billing", seconds(0), ""), GrpcStatus.INVALID_ARGUMENT,
          "'acknowledge_ids'");
    }

    @Test
    void failsWithAnUnknownIdAndNamesIt() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      assertFails(() -> acknowledgeWithin(token, "billing", seconds(10), "unknown"),
          GrpcStatus.FAILED_PRECONDITION, "'unknown'", "'billing'");
    }

    @Test
    void changesNoDeliveryOfACallWithAnUnknownId() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      publish(token, TOPIC, "second");
      List<Delivery> deliveries = stream.take(2);
      String firstId = deliveries.get(0).getAcknowledgeId();
      String secondId = deliveries.get(1).getAcknowledgeId();

      assertFails(() -> acknowledgeWithin(token, "billing", seconds(0), firstId, secondId, "unknown"),
          GrpcStatus.FAILED_PRECONDITION, "'unknown'");

      stream.assertNone(java.time.Duration.ofSeconds(2));
      acknowledge(token, "billing", firstId, secondId);
    }

    @Test
    void countsAnIdThatOneCallNamesTwiceOnce() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(60)));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();

      acknowledgeWithin(token, "billing", seconds(0), acknowledgeId, acknowledgeId);

      assertThat(stream.take().getAttempt()).isEqualTo(2);
      stream.assertNone(java.time.Duration.ofSeconds(2));
    }

    @Test
    void failsWithADeliveryThatIsAcknowledgedAlready() throws Exception {
      start();
      String token = connect();
      subscribe(token, "billing");
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();
      acknowledge(token, "billing", acknowledgeId);

      assertFails(() -> acknowledgeWithin(token, "billing", seconds(10), acknowledgeId),
          GrpcStatus.FAILED_PRECONDITION, acknowledgeId);
    }

    @Test
    void failsWithADeliveryAfterItsAcknowledgeDeadline() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setRetryPolicy(RetryPolicy.newBuilder().setMinimumBackoff(seconds(
          60)).setMaximumBackoff(seconds(60))));
      DeliveryReader stream = client.pull("billing", token);
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getAcknowledgeId();

      Thread.sleep(2_000);

      assertFails(() -> acknowledgeWithin(token, "billing", seconds(0), acknowledgeId),
          GrpcStatus.FAILED_PRECONDITION, acknowledgeId);
    }

    @Test
    void countsDeadlinesOfZeroOverHttpUntilTheDeadLetterTopic() throws Exception {
      start();
      String token = connect();
      subscribe(token, deadLetterSubscription("billing", 2).setAcknowledgeDeadline(seconds(60)));
      subscribe(token, Subscription.newBuilder().setName("dead-billing").setTopic("dead"));
      HttpDeliveryReader stream = httpClient.pull("billing", new TokenCredentials(token).toHttpAuthorization());
      publish(token, TOPIC, "first");
      List<Integer> attempts = new ArrayList<>();
      List<Integer> statusCodes = new ArrayList<>();

      for (int index = 0; index < 2; index++) {
        JsonObject delivery = stream.take();
        attempts.add(delivery.getInteger("attempt"));
        statusCodes.add(sendOverHttp(token, "/v1/subscriptions/billing:acknowledge", new JsonObject()
            .put("acknowledgeIds", new JsonArray().add(delivery.getString("acknowledgeId")))
            .put("deadline", "0s")).statusCode());
      }

      Event deadLetterEvent = client.pull("dead-billing", token).take().getEvent();
      assertThat(attempts).containsExactly(1, 2);
      assertThat(statusCodes).containsExactly(200, 200);
      assertThat(deadLetterEvent.getAttributesMap()).containsOnlyKeys("time", "deadlettersource");
    }

    @Test
    void extendsTheLeaseOfADeliveryOverHttp() throws Exception {
      start();
      String token = connect();
      subscribe(token, quickSubscription("billing").setAcknowledgeDeadline(seconds(4)));
      HttpDeliveryReader stream = httpClient.pull("billing", new TokenCredentials(token).toHttpAuthorization());
      publish(token, TOPIC, "first");
      String acknowledgeId = stream.take().getString("acknowledgeId");

      JsonResponse acknowledgment = sendOverHttp(token, "/v1/subscriptions/billing:acknowledge", new JsonObject().put(
          "acknowledgeIds", new JsonArray().add(acknowledgeId)).put("deadline", "20s"));

      assertThat(acknowledgment.statusCode()).isEqualTo(200);
      assertThat(acknowledgment.body()).isEqualTo(new JsonObject());
      stream.assertNone(java.time.Duration.ofSeconds(6));
      acknowledge(token, "billing", acknowledgeId);
    }

    @Test
    void failsOverHttpWithADeadlineOf601Seconds() throws TimeoutException {
      start();
      String token = connect();
      subscribe(token, "billing");

      JsonResponse acknowledgment = sendOverHttp(token, "/v1/subscriptions/billing:acknowledge", new JsonObject().put(
          "acknowledgeIds", new JsonArray().add("a:b")).put("deadline", "601s"));

      assertThat(acknowledgment.statusCode()).isEqualTo(400);
      assertThat(acknowledgment.body().getInteger("code")).isEqualTo(GrpcStatus.INVALID_ARGUMENT.code);
      assertThat(acknowledgment.body().getString("message")).contains("'deadline'");
    }
  }

  @Nested
  class Passwords {

    @Test
    void neverShowsAPasswordInAnAnswerOrALogLine() throws Exception {
      List<String> logLines = new ArrayList<>();
      Handler capture = new Handler() {
        @Override
        public void publish(LogRecord record) {
          logLines.add(String.valueOf(record.getMessage()) + record.getThrown());
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
      };
      Logger.getLogger("").addHandler(capture);
      try {
        start();
        String token = connect();
        subscribe(token, "billing");
        publish(token, TOPIC, "first");
        client.pull("billing", token).take();
        for (ConnectRequest.Builder request : List.of(connectRequest().setBroker("main"), ConnectRequest.newBuilder()
            .setBroker("main").setSql(SqlDriver.newBuilder().setUrl("postgresql://anne:" + PASSWORD + "@db/events")),
            ConnectRequest.newBuilder().setBroker("main").setSql(SqlDriver.newBuilder().setUrl("sqlite:events.db")
                .setUsername("anne").setPassword(PASSWORD)),
            wrongPasswordRequest())) {
          try {
            connect(request);
          } catch (ServiceFailure _) {
          }
        }
        disconnect(token);
      } finally {
        Logger.getLogger("").removeHandler(capture);
      }

      List<String> passwords = connectRequest().getSql().getPassword().isEmpty() ? List.of(PASSWORD)
          : List.of(
              PASSWORD, connectRequest().getSql().getPassword());
      for (String password : passwords) {
        assertThat(client.getResponses()).isNotEmpty().noneMatch(response -> response.contains(password));
        assertThat(logLines).noneMatch(line -> line.contains(password));
      }
    }
  }

  protected abstract List<Driver> createDrivers();

  protected abstract ConnectRequest.Builder connectRequest();

  protected abstract boolean hasEventsAfterRestart();

  protected abstract ConnectRequest.Builder wrongPasswordRequest();

  protected void start() throws TimeoutException {
    deploymentId = vertx.deployVerticle(PubSubService.create(new PubSubServiceOptions()
        .setDataDirectory(folder.resolve("data").toString())
        .setSocket(folder.resolve("pubsub.sock").toString()), createDrivers())).await(TIMEOUT);
    if (client == null) {
      client = new ServiceClient(vertx, folder.resolve("pubsub.sock"));
      httpClient = new HttpServiceClient(vertx, folder.resolve("pubsub.sock"));
    }
  }

  protected void restart() throws TimeoutException {
    vertx.undeploy(deploymentId).await(TIMEOUT);
    start();
  }

  protected String connect() throws TimeoutException {
    return connect(connectRequest().setBroker("main"));
  }

  protected String connect(ConnectRequest.Builder request) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.Connect, request.build(), null).getToken();
  }

  protected Connection connection(ConnectRequest.Builder request) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.Connect, request.build(), null);
  }

  protected GetStatusResponse status(String token) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.GetStatus, GetStatusRequest.getDefaultInstance(), token);
  }

  protected Subscription subscribe(String token, Subscription.Builder subscription) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.CreateSubscription, subscription.build(), token);
  }

  protected Subscription subscribe(String token, String name) throws TimeoutException {
    return subscribe(token, Subscription.newBuilder().setName(name).setTopic(TOPIC));
  }

  protected Subscription.Builder quickSubscription(String name) {
    return Subscription.newBuilder().setName(name).setTopic(TOPIC).setAcknowledgeDeadline(seconds(1)).setRetryPolicy(
        RetryPolicy.newBuilder().setMinimumBackoff(seconds(0)).setMaximumBackoff(seconds(0)));
  }

  protected Subscription.Builder deadLetterSubscription(String name, int maximumAttempts) {
    return quickSubscription(name).setDeadLetter(DeadLetter.newBuilder().setTopic("dead").setMaximumAttempts(
        maximumAttempts));
  }

  protected String publish(String token, String topic, String text) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.Publish, PublishRequest.newBuilder().setTopic(topic).setEvent(event(
        text)).build(), token).getEventId();
  }

  protected Event.Builder event(String text) {
    return Event.newBuilder().setType("com.example.order.created").setTextData(text);
  }

  protected void acknowledge(String token, String subscription, String... acknowledgeIds) throws TimeoutException {
    client.send(PubSubServiceGrpcClient.Acknowledge, AcknowledgeRequest.newBuilder().setName(subscription)
        .addAllAcknowledgeIds(List.of(acknowledgeIds)).build(), token);
  }

  protected void acknowledgeWithin(String token, String subscription, Duration deadline, String... acknowledgeIds)
      throws TimeoutException {
    client.send(PubSubServiceGrpcClient.Acknowledge, AcknowledgeRequest.newBuilder().setName(subscription)
        .addAllAcknowledgeIds(List.of(acknowledgeIds)).setDeadline(deadline).build(), token);
  }

  protected JsonResponse sendOverHttp(String token, String path, JsonObject body) throws TimeoutException {
    return httpClient.send(HttpMethod.POST, path, new TokenCredentials(token).toHttpAuthorization(), body);
  }

  protected void disconnect(String token) throws TimeoutException {
    client.send(PubSubServiceGrpcClient.Disconnect, DisconnectRequest.getDefaultInstance(), token);
  }

  protected List<Subscription> listSubscriptions(String token) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.ListSubscriptions, ListSubscriptionsRequest.getDefaultInstance(), token)
        .getSubscriptionsList();
  }

  protected Subscription getSubscription(String token, String name) throws TimeoutException {
    return client.send(PubSubServiceGrpcClient.GetSubscription, GetSubscriptionRequest.newBuilder().setName(name)
        .build(), token);
  }

  protected void deleteSubscription(String token, String name) throws TimeoutException {
    client.send(PubSubServiceGrpcClient.DeleteSubscription, DeleteSubscriptionRequest.newBuilder().setName(name)
        .build(), token);
  }

  protected List<ThrowingCallable> callsWithToken(String token) {
    return List.of(
        () -> status(token),
        () -> disconnect(token),
        () -> publish(token, TOPIC, "first"),
        () -> subscribe(token, "billing"),
        () -> getSubscription(token, "billing"),
        () -> listSubscriptions(token),
        () -> deleteSubscription(token, "billing"),
        () -> client.pull("billing", token),
        () -> acknowledge(token, "billing", "a:b"));
  }

  protected Duration seconds(long seconds) {
    return Duration.newBuilder().setSeconds(seconds).build();
  }

  protected void assertFails(ThrowingCallable call, GrpcStatus status, String... messageParts) {
    assertThatThrownBy(call).isInstanceOfSatisfying(ServiceFailure.class, failure -> {
      assertThat(failure.getStatus()).isEqualTo(status);
      if (messageParts.length > 0) {
        assertThat(failure.getMessage()).contains(messageParts);
      }
    });
  }
}
