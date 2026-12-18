# Pub/sub service

The service serves the gRPC service `cloudeko.pubsub.v1.PubSubService`, defined in
[service.proto](../../proto/cloudeko/pubsub/v1/service.proto), and the same calls as HTTP/JSON at the paths of that
file. Any program that can connect to the socket can call it. Every call but `Connect` sends the token of a
connection in `Authorization: Bearer <TOKEN>`, with the scheme `Bearer` in any case. A call that does not gets
`UNAUTHENTICATED` before it does anything: over gRPC as `grpc-status` 16, and over HTTP/JSON as `401` with the body
`{"code": 16, "message": "..."}`.

## Calls

| Call                 | HTTP                                          | What it does                                          |
| -------------------- | --------------------------------------------- | ----------------------------------------------------- |
| `GetStatus`          | `GET /v1/status`                              | Returns the version, and the number of open connections and backends |
| `Connect`            | `POST /v1/connections`                        | Connects to a broker, and returns the token and when it expires |
| `Disconnect`         | `POST /v1/connections:disconnect`             | Ends the connection of the token, and its streams     |
| `Publish`            | `POST /v1/topics/{topic}:publish`             | Publishes an event, and returns its id                |
| `CreateSubscription` | `POST /v1/subscriptions/{name}`               | Creates a subscription, or returns the one with the same settings |
| `GetSubscription`    | `GET /v1/subscriptions/{name}`                | Returns a subscription, with its defaults filled in   |
| `ListSubscriptions`  | `GET /v1/subscriptions`                       | Lists the subscriptions of the broker                 |
| `DeleteSubscription` | `DELETE /v1/subscriptions/{name}`             | Deletes a subscription and its waiting events, and ends its streams with `NOT_FOUND` |
| `StreamEvents`       | `GET /v1/subscriptions/{name}:stream`         | Streams the deliveries of a subscription              |
| `Acknowledge`        | `POST /v1/subscriptions/{name}:acknowledge`   | Accepts, retries or rejects a delivery                |

## Connect

| Field          | What it is                                                                              |
| -------------- | --------------------------------------------------------------------------------------- |
| `broker`       | The name of the broker: 1 to 63 lower-case letters, digits and `-`, starting with a letter |
| `memory`       | The backend is the memory of the service. Its brokers end when the service stops        |
| `sql.url`      | The database: `postgresql://<HOST>[:<PORT>]/<DATABASE>`, `mariadb://...`, `sqlserver://...`, or `sqlite:<PATH>` in the data folder |
| `sql.username` | The user of the database. Required for every scheme but `sqlite:`, which takes none     |
| `sql.password` | The password of the user. `sqlite:` takes none                                          |
| `idle_timeout` | How long the connection stays without a call: 10 s to 24 h. Default 15 min              |

The service creates its tables in the database at the first `Connect`, and updates them when a new version needs
it. The user needs the right to create tables.

## Subscriptions

| Field                          | Default | Range                                           |
| ------------------------------ | ------- | ----------------------------------------------- |
| `name`, `topic`                | None    | 1 to 255 letters, digits, `.`, `_`, `/` and `-`, starting with a letter or digit |
| `acknowledge_deadline`                 | 60 s    | 1 s to 600 s                                    |
| `retry_policy.minimum_backoff` | 10 s    | 0 to 600 s                                      |
| `retry_policy.maximum_backoff` | 600 s   | `minimum_backoff` to 600 s                      |
| `dead_letter.topic`            | None    | A topic other than `topic`                      |
| `dead_letter.maximum_attempts`     | None    | 1 to 100, set together with `dead_letter.topic` |

## Events

An event is a CloudEvent. `Publish` fills in an empty `id` with a UUID, an empty `source` with
`/brokers/<BROKER>/topics/<TOPIC>`, `spec_version` with `1.0`, and a missing `time` with the time of the call.
`type` is required. The names of other attributes are 1 to 20 lower-case letters and digits, and are not `id`,
`source`, `specversion`, `type` or `data`.

## Errors

The message of an error names the field, broker, database, subscription or delivery in quotes. An error never
contains a password, and never the message of the database: the service writes that to its log.

| Status                | When                                                                                       |
| --------------------- | ------------------------------------------------------------------------------------------ |
| `INVALID_ARGUMENT`    | A field is missing or out of its range, the service has no driver of the field, or the scheme of `sql.url` is not `postgresql`, `mariadb`, `sqlserver` or `sqlite` |
| `UNAUTHENTICATED`     | The call has no `Authorization: Bearer <TOKEN>`, or its connection ended                   |
| `PERMISSION_DENIED`   | The database refused the credentials of `Connect`                                          |
| `UNAVAILABLE`         | The database of `Connect` cannot be reached or used                                        |
| `NOT_FOUND`           | The subscription does not exist                                                            |
| `ALREADY_EXISTS`      | `CreateSubscription` names a subscription that exists with other settings                  |
| `FAILED_PRECONDITION` | `Acknowledge` names a delivery that is acknowledged, or whose deadline passed               |
| `INTERNAL`            | The backend failed during a call, with the message `The backend failed.`                   |

## Limits

| Limit                                | Value                       |
| ------------------------------------ | --------------------------- |
| Event of `Publish`                   | At most 1 MiB               |
| Message of a call                    | At most 2 MiB               |
| Deliveries of a stream not acknowledged | At most 10               |
| Database connections of a backend    | At most 8                   |
| Path of the socket, on Linux         | At most 106 bytes           |
