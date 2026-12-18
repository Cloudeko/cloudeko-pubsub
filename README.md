# Cloudeko Pub/Sub

A pub/sub service on a Unix domain socket: programs publish events to topics and read them from subscriptions, over
gRPC or HTTP/JSON. A program connects to a broker, which lives in the memory of the service or in a SQL database, and
gets a token that it names in every other call. Every event is a CloudEvent, and is delivered at least once to each
subscription of its topic.

## Get started

Start the service with its data folder and the path of its socket:

```sh
cloudeko-pubsub /var/lib/cloudeko/pubsub /var/lib/cloudeko/pubsub/pubsub.sock
```

The service serves `cloudeko.pubsub.v1.PubSubService` on the socket:

| Call                 | What it does                                                         |
| -------------------- | -------------------------------------------------------------------- |
| `GetStatus`          | Returns the version, and the number of connections and backends      |
| `Connect`            | Connects to a broker, and returns the token of the connection        |
| `Disconnect`         | Ends the connection of the token                                     |
| `Publish`            | Publishes an event to a topic                                        |
| `CreateSubscription` | Creates a subscription of a topic                                    |
| `GetSubscription`    | Returns a subscription                                               |
| `ListSubscriptions`  | Lists the subscriptions of the broker                                |
| `DeleteSubscription` | Deletes a subscription and the events that wait for it              |
| `StreamEvents`       | Streams the events of a subscription                                 |
| `Acknowledge`        | Accepts, retries or rejects a delivery of a stream                   |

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

Java 25 and Maven 3.9 or later. The tests of PostgreSQL, MariaDB and SQL Server run their database in Docker with
Testcontainers:

```sh
mvn verify
```

## License

[Apache License 2.0](LICENSE)
