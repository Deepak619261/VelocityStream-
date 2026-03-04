using EventPlayground.Producer.Services;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSingleton<KafkaProducerService>();

var app = builder.Build();

app.MapPost("/events/generate", (int count, KafkaProducerService producerService) =>
{
    if (count <= 0 || count > 100000)
    {
        return Results.BadRequest("Count must be between 1 and 100,000.");
    }

    // Run in background so we don't block the HTTP request for large batches
    _ = Task.Run(() => producerService.ProduceBatchAsync(count));

    return Results.Accepted(value: $"Accepted request to generate and send {count} events in the background.");
})
.WithName("GenerateEvents")
.WithOpenApi();

app.Run();
