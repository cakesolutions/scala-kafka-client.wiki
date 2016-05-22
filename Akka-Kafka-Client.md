## Scala Kafka Client - Akka Integration

The scala-kafka-client-akka module provides an asynchronous and non-blocking Kafka Consumer built using Akka, that 
can be useful when developing [Reactive](http://www.reactivemanifesto.org/) applications or when high throughput and scalability are required.

### Resolve

Artifacts are published to bintray here: [Bintray Repo](https://bintray.com/cakesolutions/maven) 
To resolve using sbt, add the following resolver to your build.sbt:

    resolvers += Resolver.bintrayRepo("cakesolutions", "maven")

And add the dependency:

    // Latest release:
    libraryDependencies += "net.cakesolutions" %% "scala-kafka-client-akka" % "0.7.0"

### Motivation
This module provides a configurable KafkaConsumerActor which utilises Akka to provide an asynchronous and non-blocking Kafka consumer,
which is often desirable when building highly scalable and reactive applications with a Scala stack.

The basic KafkaConsumer provided by the Kafka Java client is not thread safe and must be driven by a client poll thread,
typically from a blocking style poll loop.  While this type of approach may be adequate for many applications, there are
some known drawbacks:
 
1. Threading code must be implemented to facilitate the poll loop.
2. One thread is required per consumer.
3. Network IO and message processing occurs on the same thread, increasing round-trip latency.

The KafkaConsumerActor utilises Akka's message dispatch architecture to implement an asynchronous consumer with an
[Akka Scheduler](http://doc.akka.io/docs/akka/snapshot/scala/scheduler.html) driven poll loop that requests and buffers records from
Kafka and dispatches to the client asynchronously on a separate thread (analogous to the [Reactor Pattern](https://en.wikipedia.org/wiki/Reactor_pattern)).
 
- TODO Confirmation pattern (at least once)  - commit modes (redelivery) - caching

### Configuration

To create a KafkaConsumerActor, the dependencies in the KafkaConsumerActor.props() function need to be satisfied.  This can be
done with a Key and Value deserializer with all other consumer properties supplied in a Typesafe configuration.

```
//application.conf
{
    // Standard KafkaConsumer properties:
    bootstrap.servers = "localhost:9092",
    group.id = "test"
    enable.auto.commit = false
    auto.offset.reset = "earliest"
    topics = ["topic1"]

    //KafkaConsumerActor config
    schedule.interval = 3000 milliseconds
    unconfirmed.timeout = 3000 milliseconds
    buffer.size = 8
}
```
```scala
import cakesolutions.kafka.akka.KafkaConsumerActor

val consumer = system.actorOf(
  KafkaConsumerActor.props(conf, new StringDeserializer(), new StringDeserializer(), self)
)
```

#### KafkaConsumer.Conf and KafkaConsumerActor.Conf

An alternative approach is to provide KafkaConsumer.Conf and KafkaConsumerActor.Conf configuration case classes which can be created in the following ways:

```scala
import scala.concurrent.duration._
import cakesolutions.kafka.KafkaConsumer
import cakesolutions.kafka.akka.KafkaConsumerActor

// Configuration for the KafkaConsumer
val consumerConf = KafkaConsumer.Conf(
    new StringDeserializer,
    new StringDeserializer,
    bootstrapServers = s"localhost:9092",
    groupId = "groupId",
    enableAutoCommit = false)

// Configuration specific to the Async Consumer Actor
val actorConf = KafkaConsumerActor.Conf(List("topic1"), 1.seconds, 3.seconds)

// Create the Actor
val consumer = system.actorOf(
  KafkaConsumerActor.props(consumerConf, actorConf, self)
)

```

### Receiver Actor

In each of the above configuration examples it is assumed the Consumer Actor is created from the context of a parent actor,
which is passed to the consumer via a reference to 'self'.  This is an ActorRef to which consumed messages will be delivered and
should expect to receive `cakesolutions.kafka.akka.ConsumerRecords[K, V]` containing a batch of Java client's
[ConsumerRecords](https://kafka.apache.org/090/javadoc/org/apache/kafka/clients/consumer/ConsumerRecords.html) consumed from Kafka.

```scala
import cakesolutions.kafka.akka.KafkaConsumerActor.Confirm
import cakesolutions.kafka.akka.ConsumerRecords

class ReceiverActor extends Actor {

  // Extractor for ensuring type safe cast of records
  val recordsExt = ConsumerRecords.extractor[Int, String]

  override def receive: Receive = {
    // Type safe cast of records to correct serialisation type
    case recordsExt(records) =>
      processRecords(records.pairs)
      sender() ! Confirm(r.offsets)
  }

  // Process the whole batch of received records.
  // The first value in the tuple is the optional key of a record.
  // The second value in the tuple is the actual value from a record.
  def processRecords(records: Seq[(Option[Int], String)]) = { ... }
}
```

### Message Exchange Patterns

Once the KafkaConsumerActor is created with the required configuration, communication between the client/receiver actor and the consumer actor
is naturally via Actor messages.

#### Subscribe

```scala
import cakesolutions.kafka.akka.KafkaConsumerActor.Subscribe

case class Subscribe(offsets: Option[Offsets] = None)

consumer ! Subscribe()
```

Sent to the Consumer Actor to initiate a subscription based on initial configuration.  Initial offets may be provided to seek from a known point in each Topic+Partition
that consumer is subscribed to.  This allows the client to self manage commit offsets as described [here](https://kafka.apache.org/090/javadoc/index.html?org/apache/kafka/clients/consumer/KafkaConsumer.html)
in section "Manual Offset Control".
 
If no offsets are provided (i.e. Subscribe()), the consumer will seek (for each topic/partition) to the last committed offset as
recorded by Kafka itself, and also based on the "auto.offset.reset" client property.

Once the client has sent the consumer a Subscribe message, it can assume that the subscription will be made and any 
messages consumer will be delivered to the provided ActorRef callback.  Any failure to connect to Kafka or other exception
will be propagated via the standard [Actor Supervision](http://doc.akka.io/docs/akka/2.4.2/general/supervision.html) mechanism.

### ConsumerRecords[K, V]

```scala
import cakesolutions.kafka.akka.ConsumerRecords

case class ConsumerRecords(offsets: Offsets, records: ConsumerRecords[K, V])
```

The payload delivered to the client contains the offsets for the records sent and the Java client's `ConsumerRecords`,
which contains a sequence of Records for each Topic Partition.
The `ConsumerRecords` can be iterated and read as described in the Kafka Client docs.
The Offsets can be used when confirming the message to commit the offsets to Kafka.

### Confirm

```scala
import cakesolutions.kafka.akka.KafkaConsumerActor.Confirm

case class Confirm(offsets: Offsets, commit: Boolean = false)

consumer ! Confirm(offsets)
```

For each set of records received by the client, a corresponding `Confirm(offsets)` message should be sent back to the consumer
to acknowledge the message.  If the message is not confirmed within ("unconfirmed.timeout") it is redelivered (by default).

If commit is provided as true, they offsets are committed to Kafka.  If commit is false, the records are removed from the Consumer
Actor's buffer, but no commit to Kafka is made.

### Unsubscribe

```scala
import cakesolutions.kafka.akka.KafkaConsumerActor.Unsubscribe

case object Unsubscribe

consumer ! Unsubscribe
```

The Consumer Actor clears its state and disconnects from Kafka.
