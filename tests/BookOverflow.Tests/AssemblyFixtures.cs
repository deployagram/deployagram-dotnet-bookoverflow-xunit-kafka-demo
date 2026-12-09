using BookOverflow.Tests;
using Deployagram.XUnit;
using Xunit;

// Starts Deployagram, then Kafka and the Schema Registry, once for the test run.
[assembly: AssemblyFixture(typeof(BookOverflowRunFixture))]
