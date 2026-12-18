# Brokers, subscriptions and delivery

## Connections and brokers

A program connects to one broker with `Connect`, and names the backend of the broker: the memory of the service, or
a SQL database with its URL and credentials. The service answers with a token, which every other call sends in
`Authorization: Bearer <TOKEN>`. The token names the broker, so no other call names it.

A broker is a namespace in its backend. The broker `main` is the rows of `main` in a SQL database, or the maps of
`main` in memory. A program that connects again finds its subscriptions and the events that wait for them.

The service keeps the credentials only in memory, in the backend that uses them. Every `Connect` with the same
driver, URL, username and password shares one backend: one pool of at most 8 database connections, or 1 for SQLite. A backend closes
when its last connection ends.

A connection ends after its idle timeout without a call, unless a stream of it is open. A restart of the service
ends every connection. A call with a token of a connection that ended fails with `UNAUTHENTICATED`, before it does
anything, so the program connects again and repeats it.

## Topics and subscriptions

A program publishes an event to a topic. Each subscription of the topic at that moment gets the event. A topic with
no subscription takes the event and keeps nothing. A subscription gets only the events published after it is
created, so create it before the first event that it must not miss.

## Delivery

A stream of a subscription gets its events, each as a delivery with an id and the number of the attempt. Every open
stream of one subscription shares its events: each delivery goes to one of them. With no stream open, the events
wait: on a `sql` broker until a stream opens, on a `memory` broker until the service stops. An event is delivered
at least once, in no particular order. A stream holds at most 10 deliveries that wait for an acknowledgment.

The program acknowledges each delivery within the `acknowledge_deadline` of the subscription:

| Action   | What happens                                                                                     |
| -------- | ------------------------------------------------------------------------------------------------ |
| `ACCEPT` | The delivery is forgotten                                                                        |
| `RETRY`  | The event is sent again after `minimum_backoff`, doubling with each send up to `maximum_backoff` |
| `REJECT` | The event moves to the dead letter topic, or is dropped when the subscription has none           |

A delivery with no acknowledgment within `acknowledge_deadline`, or whose stream closes first, counts as `RETRY`. After
`maximum_attempts` sends, a retried event moves to the dead letter topic instead. An event that moves there gets the
attributes `deadletterreason`, `reject` or `attempts`, and `deadlettersource`, the topic it came from.
