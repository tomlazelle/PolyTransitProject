// A clean consumer of the packed PolyTransit packages (PT-906): it registers one transport (and optionally one outbox/inbox provider) the way the docs show,
// builds the service provider WITHOUT connecting to anything, resolves what the registration promises, and proves no other provider's SDK came along.
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Hosting;
#if S_AZURE
using PolyTransit.AzureServiceBus;
#elif S_AWS
using PolyTransit.AwsSnsSqs;
#else
using PolyTransit.RabbitMQ.Configuration;
#endif
#if S_OUTBOX_POSTGRES
using PolyTransit.Outbox.Postgres;
#elif S_OUTBOX_SQLSERVER
using PolyTransit.Outbox.SqlServer;
#elif S_OUTBOX_MONGODB
using PolyTransit.Outbox.MongoDb;
#elif S_OUTBOX_RAVENDB
using PolyTransit.Outbox.RavenDb;
#elif S_INBOX_POSTGRES
using PolyTransit.Inbox.Postgres;
#endif
using PolyTransit.Client.Outbox;
using PolyTransit.Inbox;
using PolyTransit.Outbox;
using PolyTransit.Transport;

var services = new ServiceCollection();
services.AddLogging();
services.AddMessaging(o =>
{
    o.ApplicationName = "package-consumer";
    o.UseContractRegistry("http://localhost:5050");
#if S_AZURE
    o.UseAzureServiceBus(b => b.ConnectionString = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=dGVzdA==");
#elif S_AWS
    o.UseAwsSnsSqs();
#else
    o.UseRabbitMq();
#endif
#if S_OUTBOX_POSTGRES
    o.UseOutbox(b => b.UsePostgres("Host=localhost;Database=x;Username=u;Password=p", createSchema: false, verifyDatabase: false));
#elif S_OUTBOX_SQLSERVER
    o.UseOutbox(b => b.UseSqlServer("Server=localhost;Database=x;User Id=u;Password=p;TrustServerCertificate=true", createSchema: false));
#elif S_OUTBOX_MONGODB
    o.UseOutbox(b => b.UseMongoDb("mongodb://localhost:27017", "x", createSchema: false));
#elif S_OUTBOX_RAVENDB
    o.UseOutbox(b => b.UseRavenDb(new Raven.Client.Documents.DocumentStore { Urls = ["http://localhost:8080"], Database = "x" }.Initialize(), createSchema: false));
#elif S_INBOX_POSTGRES
    o.UseInboxPostgres("Host=localhost;Database=x;Username=u;Password=p", createSchema: false);
#endif
});

await using var provider = services.BuildServiceProvider(validateScopes: true);
var transport = provider.GetRequiredService<IMessageTransport>();
var provided = (transport as ITransportCapabilities)?.Provider ?? transport.GetType().Name;
Console.WriteLine($"transport: {provided}");
#if S_OUTBOX_POSTGRES || S_OUTBOX_SQLSERVER || S_OUTBOX_MONGODB || S_OUTBOX_RAVENDB
Console.WriteLine($"outbox store: {provider.GetRequiredService<IOutboxStore>().GetType().Name}");
_ = provider.GetRequiredService<IMessageOutbox>();
#elif S_INBOX_POSTGRES
Console.WriteLine($"inbox store: {provider.GetRequiredService<IInboxStore>().GetType().Name}");
#endif

// Dependency isolation: only this scenario's broker SDK may be loaded or shipped next to the app.
var forbidden = new Dictionary<string, string[]>
{
    ["rabbitmq"] = ["Azure.Messaging.ServiceBus", "AWSSDK.SQS", "AWSSDK.SimpleNotificationService"],
    ["azure"] = ["RabbitMQ.Client", "AWSSDK.SQS", "AWSSDK.SimpleNotificationService"],
    ["aws"] = ["RabbitMQ.Client", "Azure.Messaging.ServiceBus"],
};
var key = "rabbitmq";
#if S_AZURE
key = "azure";
#elif S_AWS
key = "aws";
#endif
var shipped = Directory.EnumerateFiles(AppContext.BaseDirectory, "*.dll").Select(Path.GetFileNameWithoutExtension).ToHashSet(StringComparer.OrdinalIgnoreCase);
var leaked = forbidden[key].Where(shipped.Contains).ToList();
if (leaked.Count > 0) { Console.Error.WriteLine("ISOLATION FAILURE: also shipped: " + string.Join(", ", leaked)); return 1; }
Console.WriteLine("isolation: ok");
return 0;
