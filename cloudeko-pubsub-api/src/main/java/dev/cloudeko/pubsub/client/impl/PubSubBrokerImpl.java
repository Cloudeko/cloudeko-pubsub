package dev.cloudeko.pubsub.client.impl;

import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.DeadLetter;
import dev.cloudeko.pubsub.api.v1.DeleteSubscriptionRequest;
import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.api.v1.DisconnectRequest;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcClient;
import dev.cloudeko.pubsub.api.v1.PublishRequest;
import dev.cloudeko.pubsub.api.v1.PublishResponse;
import dev.cloudeko.pubsub.api.v1.PullRequest;
import dev.cloudeko.pubsub.api.v1.RetryPolicy;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.client.PubSubBroker;
import dev.cloudeko.pubsub.client.PubSubEvent;
import dev.cloudeko.pubsub.client.PubSubException;
import dev.cloudeko.pubsub.client.PubSubSubscription;
import dev.cloudeko.pubsub.client.SubscriptionOptions;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.grpc.client.GrpcClientResponse;
import io.vertx.grpc.common.GrpcStatus;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

final class PubSubBrokerImpl implements PubSubBroker {

  private final PubSubClientImpl client;
  private final String name;
  private final BrokerConnection connection;
  private final Set<PubSubSubscriptionImpl> subscriptions = ConcurrentHashMap.newKeySet();

  PubSubBrokerImpl(PubSubClientImpl client, String name, BrokerConnection connection) {
    this.client = client;
    this.name = name;
    this.connection = connection;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public Future<String> publish(String topic, PubSubEvent event) {
    PublishRequest request = PublishRequest.newBuilder().setTopic(topic).setEvent(toEvent(event)).build();
    return connection.send(token -> client.send(PubSubServiceGrpcClient.Publish, request, token))
        .map(PublishResponse::getEventId);
  }

  @Override
  public Future<PubSubSubscription> subscription(SubscriptionOptions options) {
    Subscription request;
    try {
      request = toSubscription(options);
    } catch (IllegalArgumentException failure) {
      return Future.failedFuture(failure);
    }
    return connection.send(token -> client.send(PubSubServiceGrpcClient.CreateSubscription, request, token))
        .compose(subscription -> {
          PubSubSubscriptionImpl pubSubSubscription = new PubSubSubscriptionImpl(this, subscription.getName());
          subscriptions.add(pubSubSubscription);
          return Future.succeededFuture(pubSubSubscription);
        });
  }

  @Override
  public Future<Boolean> deleteSubscription(String name) {
    DeleteSubscriptionRequest request = DeleteSubscriptionRequest.newBuilder().setName(name).build();
    return connection.send(token -> client.send(PubSubServiceGrpcClient.DeleteSubscription, request, token))
        .map(true)
        .recover(failure -> failure instanceof PubSubException pubSubException
            && pubSubException.getStatus() == GrpcStatus.NOT_FOUND
                ? Future.succeededFuture(false)
                : Future.failedFuture(failure));
  }

  @Override
  public Future<Void> close() {
    Future<String> token = connection.close();
    client.forget(this);
    List<Future<Void>> closures = List.copyOf(subscriptions).stream().map(PubSubSubscriptionImpl::close).toList();
    return Future.join(closures)
        .compose(_ -> token)
        .compose(lastToken -> client.send(PubSubServiceGrpcClient.Disconnect, DisconnectRequest.getDefaultInstance(),
            lastToken))
        .<Void> mapEmpty()
        .recover(failure -> failure instanceof PubSubException pubSubException
            && pubSubException.getStatus() == GrpcStatus.UNAUTHENTICATED
                ? Future.succeededFuture()
                : Future.failedFuture(failure));
  }

  Vertx getVertx() {
    return client.getVertx();
  }

  Future<GrpcClientResponse<PullRequest, Delivery>> pull(String subscription) {
    PullRequest request = PullRequest.newBuilder().setName(subscription).build();
    return connection.send(token -> client.openResponse(PubSubServiceGrpcClient.Pull, request, token));
  }

  Future<Void> acknowledge(AcknowledgeRequest request) {
    return connection.send(token -> client.send(PubSubServiceGrpcClient.Acknowledge, request, token)).mapEmpty();
  }

  void forget(PubSubSubscriptionImpl subscription) {
    subscriptions.remove(subscription);
  }

  private Event toEvent(PubSubEvent event) {
    Event.Builder message = Event.newBuilder();
    if (event.getId() != null) {
      message.setId(event.getId());
    }
    if (event.getSource() != null) {
      message.setSource(event.getSource());
    }
    if (event.getType() != null) {
      message.setType(event.getType());
    }
    event.getAttributes().forEach((name, text) -> message.putAttributes(name, AttributeValue.newBuilder()
        .setCeString(text).build()));
    if (event.getSubject() != null) {
      message.putAttributes("subject", AttributeValue.newBuilder().setCeString(event.getSubject()).build());
    }
    if (event.getTime() != null) {
      message.putAttributes("time", AttributeValue.newBuilder().setCeTimestamp(Timestamp.newBuilder().setSeconds(event
          .getTime().getEpochSecond()).setNanos(event.getTime().getNano())).build());
    }
    if (event.getDataContentType() != null) {
      message.putAttributes("datacontenttype", AttributeValue.newBuilder().setCeString(event.getDataContentType())
          .build());
    }
    if (event.getData() != null) {
      message.setBinaryData(ByteString.copyFrom(event.getData().getBytes()));
    }
    return message.build();
  }

  private Subscription toSubscription(SubscriptionOptions options) {
    if (options.getName() == null) {
      throw new IllegalArgumentException("Field 'name' is missing.");
    }
    if (options.getTopic() == null) {
      throw new IllegalArgumentException("Field 'topic' is missing.");
    }
    if ((options.getDeadLetterTopic() == null) != (options.getMaximumAttempts() == 0)) {
      throw new IllegalArgumentException("Fields 'deadLetterTopic' and 'maximumAttempts' must be set both or neither.");
    }
    Subscription.Builder subscription = Subscription.newBuilder().setName(options.getName()).setTopic(options
        .getTopic());
    if (options.getAcknowledgeDeadline() > 0) {
      subscription.setAcknowledgeDeadline(Duration.newBuilder()
          .setSeconds(options.getAcknowledgeDeadline() / 1000)
          .setNanos((int) (options.getAcknowledgeDeadline() % 1000) * 1_000_000));
    }
    if (options.getMinimumBackoff() >= 0 || options.getMaximumBackoff() >= 0) {
      RetryPolicy.Builder retryPolicy = RetryPolicy.newBuilder();
      if (options.getMinimumBackoff() >= 0) {
        retryPolicy.setMinimumBackoff(Duration.newBuilder()
            .setSeconds(options.getMinimumBackoff() / 1000)
            .setNanos((int) (options.getMinimumBackoff() % 1000) * 1_000_000));
      }
      if (options.getMaximumBackoff() >= 0) {
        retryPolicy.setMaximumBackoff(Duration.newBuilder()
            .setSeconds(options.getMaximumBackoff() / 1000)
            .setNanos((int) (options.getMaximumBackoff() % 1000) * 1_000_000));
      }
      subscription.setRetryPolicy(retryPolicy);
    }
    if (options.getDeadLetterTopic() != null) {
      subscription.setDeadLetter(DeadLetter.newBuilder().setTopic(options.getDeadLetterTopic()).setMaximumAttempts(options
          .getMaximumAttempts()));
    }
    return subscription.build();
  }
}
