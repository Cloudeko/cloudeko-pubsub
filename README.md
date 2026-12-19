# Cloudeko Pub/Sub

A pub/sub service on a Unix domain socket: programs publish events to topics and read them from subscriptions, over
gRPC or HTTP/JSON. A program connects to a broker, which lives in the service's memory or in a SQL database, and
gets a token that it names in every other call. Every event is a CloudEvent, and is delivered at least once to each
of its topic's subscriptions.

## Get started

Start the service with its data folder and its socket's path:

```sh
cloudeko-pubsub /var/lib/cloudeko/pubsub /var/lib/cloudeko/pubsub/pubsub.sock
```

The service serves `cloudeko.pubsub.v1.PubSubService` on the socket:

| Call                 | What it does                                                         |
| -------------------- | -------------------------------------------------------------------- |
| `GetStatus`          | Returns the version, and how many connections and backends it has   |
| `Connect`            | Connects to a broker, and returns the connection's token            |
| `Disconnect`         | Ends the token's connection                                          |
| `Publish`            | Publishes an event to a topic                                        |
| `CreateSubscription` | Creates a subscription to a topic                                    |
| `GetSubscription`    | Returns a subscription                                               |
| `ListSubscriptions`  | Lists the broker's subscriptions                                     |
| `DeleteSubscription` | Deletes a subscription and the events that wait for it              |
| `Pull`               | Streams a subscription's events                                      |
| `Acknowledge`        | Forgets a stream's deliveries, or gives them a new deadline          |

## Modules

| Module                          | What it has                                                                |
| ------------------------------- | -------------------------------------------------------------------------- |
| `cloudeko-pubsub-api`           | The protocol in [proto/](proto/), its Java messages and Vert.x gRPC stubs, and the Java client |
| `cloudeko-pubsub`               | The service, its connections, the delivery rules and the driver contract   |
| `cloudeko-pubsub-memory`        | The `memory` driver                                                        |
| `cloudeko-pubsub-sql`           | The `sql` driver for PostgreSQL, MariaDB, SQL Server and SQLite: the tables and their migrations |
| `cloudeko-pubsub-dist`          | The command `cloudeko-pubsub` with every driver, and its native binary     |

## Documentation

- Concept: [Brokers, subscriptions and delivery](docs/concepts/brokers-subscriptions-and-delivery.md)
- How to: [Publish and subscribe from Java](docs/how-to/publish-and-subscribe-from-java.md)
- How to: [Publish and subscribe with curl](docs/how-to/publish-and-subscribe-with-curl.md)
- How to: [Build the native image](docs/how-to/build-the-native-image.md)
- Reference: [Pub/sub service](docs/reference/pubsub-service.md)
- Reference: [Command](docs/reference/command.md)

## Run the tests

Java 25 and Maven 3.9 or later. The PostgreSQL, MariaDB and SQL Server tests run their database in Docker with
Testcontainers:

```sh
mvn verify
```

## License

[Apache License 2.0](LICENSE)
