using System.Text.Json;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Deployagram.Core;
using Deployagram.WireMock;
using WireMock.RequestBuilders;
using WireMock.ResponseBuilders;
using WireMock.Server;
using Xunit;

namespace BookOverflow.Tests;

public sealed class BookOverflowResourceTest(BookOverflowRunFixture run)
{
    private static readonly string BookJson = """{"name":"Refactoring","edition":"1st","format":"paperback","authors":["Fowler Martin","Beck Kent"]}""";

    [Fact]
    public async Task CallCForBook()
    {
        using var classicBooks = WireMockServer.Start();
        new WireMockRecorder(run.Logger!, "BookOverflow", "ClassicBooks").Attach(classicBooks);
        GivenClassicBooksHasABook(classicBooks);

        var response = await WhenAReaderAsksForABook(classicBooks);

        ThenTheReaderGetsTheBook(response);
        ThenTheSuggestionIsPublished();
    }

    // Given: ClassicBooks has a book. The application's call to it must ask for JSON.
    private static void GivenClassicBooksHasABook(WireMockServer classicBooks)
    {
        classicBooks
            .Given(Request.Create().WithPath("/ClassicBooks/random").WithHeader("Accept", "application/json").UsingGet())
            .RespondWith(Response.Create().WithStatusCode(200).WithHeader("Content-Type", "application/json").WithBody(BookJson));
    }

    // When: AliceA calls BookOverflow over HTTP for a suggestion for the reader's email.
    private async Task<(int Status, string Body)> WhenAReaderAsksForABook(WireMockServer classicBooks)
    {
        await using var app = await BookOverflowTestServer.StartAsync(new Uri(classicBooks.Url!), run);
        var url = new Uri($"{app.Url}BookOverflow/suggestion?email={Uri.EscapeDataString(BookOverflowEnvironment.Email)}");
        using var http = new HttpClient();
        var result = await Inbound.GetAsync(run.Logger!, http, BookOverflowEnvironment.Caller, BookOverflowEnvironment.CalleeName, url);
        return (result.Status, result.Body);
    }

    // Then: AliceA gets the book back, as JSON.
    private static void ThenTheReaderGetsTheBook((int Status, string Body) response)
    {
        Assert.Equal(200, response.Status);
        Assert.Equal(JsonDocument.Parse(BookJson).RootElement.ToString(), JsonDocument.Parse(response.Body).RootElement.ToString());
    }

    // Then: the suggestion for the reader is on the topic, as an Avro message.
    private void ThenTheSuggestionIsPublished()
    {
        var kafka = run.Kafka;
        using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = kafka.SchemaRegistryUrl });
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
            {
                BootstrapServers = kafka.BootstrapServers,
                GroupId = "bookoverflow-test-" + Guid.NewGuid(),
                AutoOffsetReset = AutoOffsetReset.Earliest,
            })
            .Build();
        consumer.Subscribe(BookOverflowEnvironment.Topic);
        var result = consumer.Consume(TimeSpan.FromSeconds(20)) ?? throw new Xunit.Sdk.XunitException("No message was published.");

        var deserializer = new AvroDeserializer<GenericRecord>(registry);
        var value = deserializer.DeserializeAsync(result.Message.Value, false, new SerializationContext(MessageComponentType.Value, BookOverflowEnvironment.Topic)).GetAwaiter().GetResult();
        Assert.Equal(BookOverflowEnvironment.Email, value["email"]);
        var suggestion = (GenericRecord)value["suggestion"];
        Assert.Equal("Refactoring", suggestion["name"]);
        Assert.Equal("1st", suggestion["edition"]);
        Assert.Equal("paperback", suggestion["format"]);
    }
}
