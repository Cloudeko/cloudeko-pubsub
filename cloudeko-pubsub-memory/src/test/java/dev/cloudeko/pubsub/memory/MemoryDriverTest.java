package dev.cloudeko.pubsub.memory;

import static org.assertj.core.api.Assertions.assertThat;

import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.driver.Backend;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.tests.VertxTest;
import java.nio.file.Path;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

class MemoryDriverTest extends VertxTest {

  private final MemoryDriver driver = new MemoryDriver();

  @Test
  void isNamedAfterItsField() {
    assertThat(driver.getName()).isEqualTo("memory");
  }

  @Test
  void normalizesTheMemoryToItself() {
    assertThat(driver.normalize(new BackendSpecification.Memory(), Path.of("/data")))
        .isEqualTo(new BackendSpecification.Memory());
  }

  @Test
  void givesTheSameBrokerForTheSameName() throws TimeoutException {
    Backend backend = driver.connect(vertx, new BackendSpecification.Memory()).await(TIMEOUT);

    assertThat(backend.broker("main")).isSameAs(backend.broker("main")).isNotSameAs(backend.broker("other"));
  }

  @Test
  void keepsTheBrokersWhenTheBackendCloses() throws TimeoutException {
    Backend backend = driver.connect(vertx, new BackendSpecification.Memory()).await(TIMEOUT);
    backend.broker("main").createSubscription(Subscription.newBuilder().setName("billing").setTopic("orders").build())
        .await(TIMEOUT);

    backend.close().await(TIMEOUT);
    Backend secondBackend = driver.connect(vertx, new BackendSpecification.Memory()).await(TIMEOUT);

    assertThat(secondBackend.broker("main").listSubscriptions().await(TIMEOUT)).extracting(Subscription::getName)
        .containsExactly("billing");
  }

  @Test
  void keepsTheBrokersOfEachDriverApart() throws TimeoutException {
    driver.connect(vertx, new BackendSpecification.Memory()).await(TIMEOUT).broker("main").createSubscription(Subscription
        .newBuilder().setName("billing").setTopic("orders").build()).await(TIMEOUT);

    Backend otherBackend = new MemoryDriver().connect(vertx, new BackendSpecification.Memory()).await(TIMEOUT);

    assertThat(otherBackend.broker("main").listSubscriptions().await(TIMEOUT)).isEmpty();
  }
}
