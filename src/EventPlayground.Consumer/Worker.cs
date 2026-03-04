using Confluent.Kafka;
using EventPlayground.Shared.Data;
using EventPlayground.Shared.Models;
using Microsoft.EntityFrameworkCore;
using System.Text.Json;

namespace EventPlayground.Consumer;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConfiguration _configuration;
    private readonly IServiceProvider _serviceProvider;

    public Worker(ILogger<Worker> logger, IConfiguration configuration, IServiceProvider serviceProvider)
    {
        _logger = logger;
        _configuration = configuration;
        _serviceProvider = serviceProvider;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var bootstrapServers = _configuration["KafkaSettings:BootstrapServers"] ?? "localhost:9092";
        var topic = _configuration["KafkaSettings:TopicName"] ?? "user-events";
        var groupId = _configuration["KafkaSettings:GroupId"] ?? "events-consumer-group";

        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false // Manual commit for at-least-once delivery guarantee
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(topic);

        _logger.LogInformation("Consumer Started. Subscribed to topic: {Topic}", topic);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = consumer.Consume(stoppingToken);

                    if (consumeResult != null)
                    {
                        await ProcessMessageAsync(consumeResult.Message.Value, consumeResult.TopicPartitionOffset, stoppingToken);
                        
                        // Commit offset after successful processing
                        consumer.Commit(consumeResult);
                    }
                }
                catch (ConsumeException e)
                {
                    _logger.LogError(e, "Error occurred while consuming message.");
                }
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Consumer is shutting down.");
        }
        finally
        {
            consumer.Close();
        }
    }

    private async Task ProcessMessageAsync(string messageValue, TopicPartitionOffset offset, CancellationToken stoppingToken)
    {
        try
        {
            var userEvent = JsonSerializer.Deserialize<Event>(messageValue);

            if (userEvent != null)
            {
                using var scope = _serviceProvider.CreateScope();
                var dbContext = scope.ServiceProvider.GetRequiredService<ApplicationDbContext>();

                dbContext.Events.Add(userEvent);
                await dbContext.SaveChangesAsync(stoppingToken);
                
                _logger.LogInformation("Successfully processed message -> DB. Offset: {Offset}, Action: {Action}", offset.Offset.Value, userEvent.Action);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to process message or insert into DB. Message body: {MessageBody}", messageValue);
            throw; // Propagate error upstream so the offset is not committed
        }
    }
}
