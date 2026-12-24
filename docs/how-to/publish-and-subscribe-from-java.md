# Publish and subscribe from Java

1. Import the Vert.x BOM `io.vertx:vertx-dependencies` 5.2.1 or later, and add the API:

   <!-- x-release-please-released-start-version -->
   ```xml
   <dependency>
     <groupId>dev.cloudeko</groupId>
     <artifactId>cloudeko-pubsub-api</artifactId>
     <version>0.1.1</version>
   </dependency>
   ```
   <!-- x-release-please-released-end -->

2. Create a client on the service's socket, and connect to a broker:

   ```java
   PubSubClient client = PubSubClient.create(vertx, new PubSubClientOptions()
       .setSocket("/var/lib/cloudeko/pubsub/pubsub.sock"));
   Future<PubSubBroker> broker = client.connect("main", new ConnectOptions()
       .setDriver(BrokerDriver.SQL)
       .setUrl("postgresql://db.example.com:5432/events")
       .setUsername("events")
       .setPassword(password));
   ```

3. Create a subscription, and handle its events:

   ```java
   broker.compose(connection -> connection.subscription(new SubscriptionOptions()
           .setName("billing")
           .setTopic("orders")))
       .onSuccess(subscription -> subscription.handler(delivery -> bill(delivery.getEvent())
           .compose(_ -> delivery.acknowledge())
           .recover(_ -> delivery.acknowledgeWithin(0))));
   ```

4. Publish an event:

   ```java
   broker.compose(connection -> connection.publish("orders", new PubSubEvent()
       .setType("com.example.order.created")
       .setSubject(orderId)
       .setDataContentType("application/json")
       .setData(order.toBuffer())));
   ```

## Check the result

The handler gets the event, with the id that `publish` returned. An event that the handler does not acknowledge
within the acknowledgment deadline, or that it gives a deadline of 0, is sent again after the subscription's
backoff. A handler that needs longer calls `acknowledgeWithin` with the time it needs, up to 600 s.

## Connect again

When the service restarts, or a connection ends, a call fails with `UNAUTHENTICATED`. The broker connects again with
its options and repeats the call once. A subscription opens a new stream, after 1 s, then doubling up to 30 s, until
it can. It ends with an exception only when its subscription is deleted or the service refuses its request.

## Close

`client.close()` closes every subscription and disconnects every broker.
