package dev.cloudeko.pubsub.tests;

import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.driver.Backend;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.driver.Broker;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.driver.Lease;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

public final class FakeDriver implements Driver {

  private final List<BackendSpecification> specifications = new ArrayList<>();
  private int closeCount;
  private Throwable failure;

  public List<BackendSpecification> getSpecifications() {
    return specifications;
  }

  public int getCloseCount() {
    return closeCount;
  }

  public void setFailure(Throwable failure) {
    this.failure = failure;
  }

  public Backend createBackend() {
    return new Backend() {
      @Override
      public Broker getBroker(String name) {
        return new FakeBroker(name);
      }

      @Override
      public Future<Void> close() {
        closeCount++;
        return Future.succeededFuture();
      }
    };
  }

  @Override
  public String getName() {
    return "sql";
  }

  @Override
  public BackendSpecification normalize(BackendSpecification specification, Path dataDirectory) {
    BackendSpecification.Sql sql = (BackendSpecification.Sql) specification;
    return new BackendSpecification.Sql(sql.url().toLowerCase(Locale.ROOT), sql.username(), sql.password());
  }

  @Override
  public Future<Backend> connect(Vertx vertx, BackendSpecification specification) {
    specifications.add(specification);
    return failure == null ? Future.succeededFuture(createBackend()) : Future.failedFuture(failure);
  }

  private record FakeBroker(String getName) implements Broker {

    @Override
    public Future<String> publish(String topic, Event event) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Future<Subscription> createSubscription(Subscription subscription) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Future<Optional<Subscription>> getSubscription(String name) {
      return Future.succeededFuture(Optional.of(Subscription.newBuilder().setName(name).setTopic("orders").build()));
    }

    @Override
    public Future<List<Subscription>> listSubscriptions() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Future<Boolean> deleteSubscription(String name) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Future<List<Lease>> lease(String subscription, int count) {
      return Future.succeededFuture(List.of());
    }

    @Override
    public Future<Void> acknowledge(String subscription, List<String> acknowledgeIds) {
      return Future.succeededFuture();
    }

    @Override
    public Future<Void> setDeadline(String subscription, List<String> acknowledgeIds, Duration deadline) {
      return Future.succeededFuture();
    }
  }
}
