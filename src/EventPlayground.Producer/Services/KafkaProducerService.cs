using Confluent.Kafka;
using EventPlayground.Shared.Models;
using System.Text.Json;

namespace EventPlayground.Producer.Services;

public class KafkaProducerService : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _topic;
    private readonly ILogger<KafkaProducerService> _logger;

    public KafkaProducerService(IConfiguration configuration, ILogger<KafkaProducerService> logger)
    {
        _logger = logger;
        _topic = configuration["KafkaSettings:TopicName"] ?? "user-events";
        var bootstrapServers = configuration["KafkaSettings:BootstrapServers"] ?? "localhost:9092";

        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            ClientId = "dotnet-producer-service",
            Acks = Acks.All
        };

        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task ProduceBatchAsync(int count)
    {
        _logger.LogInformation("Generating and sending {Count} events...", count);
        
        var actions = new[] { "signup", "login", "update_profile", "delete_account", "purchase" };
        var random = new Random();

        for (int i = 0; i < count; i++)
        {
            var userEvent = new Event
            {
                Id = Guid.NewGuid().ToString(),
                UserId = Guid.NewGuid().ToString(),
                Action = actions[random.Next(actions.Length)],
                CreatedAt = DateTime.UtcNow
            };

            var message = new Message<string, string>
            {
                Key = userEvent.UserId,
                Value = JsonSerializer.Serialize(userEvent)
            };

            await _producer.ProduceAsync(_topic, message);
            
            if (i > 0 && i % 1000 == 0)
            {
                _logger.LogInformation("Sent {Count} events...", i);
            }
        }

        _logger.LogInformation("Successfully sent {Count} events.", count);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(10));
        _producer.Dispose();
    }
}
