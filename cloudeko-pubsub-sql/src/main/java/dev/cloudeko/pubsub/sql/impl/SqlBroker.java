package dev.cloudeko.pubsub.sql.impl;

import static dev.cloudeko.database.filter.Filter.and;
import static dev.cloudeko.database.filter.Filter.eq;
import static dev.cloudeko.database.filter.Filter.notExists;

import com.google.protobuf.InvalidProtocolBufferException;
import dev.cloudeko.data.Conflict;
import dev.cloudeko.data.Database;
import dev.cloudeko.data.Table;
import dev.cloudeko.database.DeleteQuery;
import dev.cloudeko.database.Query;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.delivery.DeliveryPolicy;
import dev.cloudeko.pubsub.driver.Broker;
import dev.cloudeko.pubsub.driver.Lease;
import dev.cloudeko.pubsub.sql.table.DeliveryRow;
import dev.cloudeko.pubsub.sql.table.EventRow;
import dev.cloudeko.pubsub.sql.table.SubscriptionRow;
import io.vertx.core.Future;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class SqlBroker implements Broker {

  private final String name;
  private final Database database;
  private final Table<SubscriptionRow> subscriptions;
  private final Table<EventRow> events;
  private final Table<DeliveryRow> deliveries;
  private final Map<String, SqlTopic> topicByName = new HashMap<>();

  SqlBroker(String name, Database database) {
    this.name = name;
    this.database = database;
    this.subscriptions = database.table(SubscriptionRow.getDefaultInstance());
    this.events = database.table(EventRow.getDefaultInstance());
    this.deliveries = database.table(DeliveryRow.getDefaultInstance());
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public Future<String> publish(String topic, Event event) {
    return database.transaction(_ -> getTopic(topic).publish(event)).map(event.getId());
  }

  @Override
  public Future<Subscription> createSubscription(Subscription subscription) {
    SubscriptionRow row = SubscriptionRow.newBuilder()
        .setBroker(name)
        .setName(subscription.getName())
        .setTopic(subscription.getTopic())
        .setSubscription(subscription.toByteString())
        .build();
    return subscriptions.execute(List.of(row), Conflict.ignore())
        .compose(_ -> getSubscription(subscription.getName()))
        .map(existing -> existing.orElseThrow(() -> new IllegalStateException("Subscription '"
            + subscription.getName() + "' was deleted while it was created.")));
  }

  @Override
  public Future<Optional<Subscription>> getSubscription(String subscription) {
    Query query = subscriptions.query().where(and(eq("broker", name), eq("name", subscription)));
    return subscriptions.first(query).map(row -> row.map(this::toSubscription));
  }

  @Override
  public Future<List<Subscription>> listSubscriptions() {
    Query query = subscriptions.query().where(eq("broker", name)).orderBy("name");
    return subscriptions.list(query).map(rows -> rows.stream().map(this::toSubscription).toList());
  }

  @Override
  public Future<Boolean> deleteSubscription(String subscription) {
    DeleteQuery deletion = subscriptions.delete().where(and(eq("broker", name), eq("name", subscription)));
    return database.transaction(_ -> subscriptions.execute(deletion)
        .compose(rowCount -> rowCount == 0 ? Future.succeededFuture(false) : deleteDeliveries(subscription)));
  }

  @Override
  public Future<List<Lease>> lease(String subscriptionName, int count) {
    return findSubscription(subscriptionName).compose(subscription -> subscription.lease(count));
  }

  @Override
  public Future<Void> acknowledge(String subscriptionName, List<String> acknowledgeIds) {
    return findSubscription(subscriptionName).compose(subscription -> subscription.acknowledge(acknowledgeIds));
  }

  @Override
  public Future<Void> setDeadline(String subscriptionName, List<String> acknowledgeIds, Duration deadline) {
    return findSubscription(subscriptionName).compose(subscription -> subscription.setDeadline(acknowledgeIds, deadline));
  }

  SqlTopic getTopic(String name) {
    return topicByName.computeIfAbsent(name, _ -> new SqlTopic(this, name));
  }

  Database getDatabase() {
    return database;
  }

  Table<DeliveryRow> getDeliveries() {
    return deliveries;
  }

  Table<SubscriptionRow> getSubscriptions() {
    return subscriptions;
  }

  Table<EventRow> getEvents() {
    return events;
  }

  Future<Void> deleteEventWithoutDeliveries(String id) {
    Query deliveriesOfEvent = deliveries.query().on("broker", "broker").on("event_id", "id");
    return events.execute(events.delete().where(and(eq("broker", name), eq("id", id), notExists(deliveriesOfEvent))))
        .mapEmpty();
  }

  Event toEvent(EventRow row) {
    try {
      return Event.parseFrom(row.getEvent());
    } catch (InvalidProtocolBufferException failure) {
      throw new IllegalStateException("Event row '" + row.getId() + "' of broker '" + name
          + "' does not hold an event.", failure);
    }
  }

  private Future<SqlSubscription> findSubscription(String subscription) {
    return getSubscription(subscription)
        .map(existing -> existing.orElseThrow(() -> new StatusException(GrpcStatus.NOT_FOUND, "Subscription '"
            + subscription + "' does not exist.")))
        .map(existing -> new SqlSubscription(this, subscription, new DeliveryPolicy(existing)));
  }

  private Future<Boolean> deleteDeliveries(String subscription) {
    DeleteQuery deletion = deliveries.delete().where(and(eq("broker", name), eq("subscription", subscription)));
    Query deliveriesOfEvent = deliveries.query().on("broker", "broker").on("event_id", "id");
    DeleteQuery eventDeletion = events.delete().where(and(eq("broker", name), notExists(deliveriesOfEvent)));
    return deliveries.execute(deletion).compose(_ -> events.execute(eventDeletion)).map(true);
  }

  private Subscription toSubscription(SubscriptionRow row) {
    try {
      return Subscription.parseFrom(row.getSubscription());
    } catch (InvalidProtocolBufferException failure) {
      throw new IllegalStateException("Subscription row '" + row.getName() + "' of broker '" + name
          + "' does not hold a subscription.", failure);
    }
  }
}
