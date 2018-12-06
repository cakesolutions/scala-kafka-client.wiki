The scala-kafka-client-akka module provides configurable Akka Actor components to support asynchronous and non blocking streaming of data
to and from an Apache Kafka cluster.  The primary components provided are the `net.cakesolutions.akka.KafkaConsumerActor`
 and the `net.cakesolutions.akka.KafkaProducerActor` that can be easily created and integrated into a Akka based application.

### Resolve

Artifacts are published to bintray here: [Bintray Repo](https://bintray.com/cakesolutions/maven) 
To resolve using sbt, add the following resolver to your build.sbt:

    resolvers += Resolver.bintrayRepo("cakesolutions", "maven")

And add the dependency:

	// Latest release for Kafka 2.1.0:
    libraryDependencies += "net.cakesolutions" %% "scala-kafka-client-akka" % "2.1.0"

	// Latest release for Kafka 2.0.0:
    libraryDependencies += "net.cakesolutions" %% "scala-kafka-client-akka" % "2.0.0"
    
	// Latest release for Kafka 1.1.1:
    libraryDependencies += "net.cakesolutions" %% "scala-kafka-client-akka" % "1.1.1"

    // Latest release for Kafka 0.11.0.x:
    libraryDependencies += "net.cakesolutions" %% "scala-kafka-client-akka" % "0.11.0.0"
    
    // Latest release for Kafka 0.10.x.x:
    libraryDependencies += "net.cakesolutions" %% "scala-kafka-client-akka" % "0.10.2.2"

### Motivation
[Apache Kafka](http://kafka.apache.org/) is a real-time, fault tolerant and highly scalable message broker/ commit log.  Huge volumes of data can be streamed
through a Kafka Cluster, which can provide HA and delivery guarantees.
[Akka](akka.io) is an Open Source toolkit written in Scala for building highly concurrent, distributed and message driven applications.
In combination, these two technologies provides an excellent platform for building custom high-throughput and scalable data pipelines. They also form a key
part of the hugely popular [SMACK Stack](http://datastrophic.io/data-processing-platforms-architectures-with-spark-mesos-akka-cassandra-and-kafka/).

This module provides Akka Actor components that simplify the integration of these technologies using the Apache Kafka Java client under the hood.

The Java driver can be used directly, although the basic KafkaConsumer provided by the Kafka Java client is not thread safe and must be driven by a client poll thread,
typically from a blocking style poll loop.  While this type of approach may be adequate for many applications, there are
some clear drawbacks:
 
1. Threading code must be implemented to facilitate the poll loop.
2. One thread is required per consumer.
3. Network IO and message processing occurs on the same thread, increasing round-trip latency.

The KafkaConsumerActor provided by this module utilises Akka's message dispatch architecture to implement an asynchronous consumer with an
[Akka Scheduler](http://doc.akka.io/docs/akka/snapshot/scala/scheduler.html) driven poll loop that requests and buffers records from
Kafka and dispatches to a receiving Actor asynchronously on a separate thread (analogous to the [Reactor Pattern](https://en.wikipedia.org/wiki/Reactor_pattern)).

Other approaches to building streaming applications with Kafka also include:

 1. [Reactive Kafka](https://github.com/akka/reactive-kafka) - A Reactive Streams API maintained by the Akka core team to stream data using Scala or Java.
 2. [Kafka Streams](http://www.confluent.io/blog/introducing-kafka-streams-stream-processing-made-simple) - A Java based stream processing library.
 
See [Consumer Configuration](KafkaConsumerActor Configuration) for a description of how to configure a KafkaConsumerActor.