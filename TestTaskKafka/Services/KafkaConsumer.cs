using System;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace TestTaskKafka.Services;

public class KafkaConsumerService : BackgroundService
{
    private readonly ILogger<KafkaConsumerService> _logger;
    private readonly EventObservable _eventObservable;

    private readonly string _bootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? "localhost:9092";
    private readonly string _topic = Environment.GetEnvironmentVariable("KAFKA_TOPIC") ?? "user-events";
    private readonly string _groupId = Environment.GetEnvironmentVariable("KAFKA_GROUP_ID") ?? "default-group";
    
    public KafkaConsumerService(
        ILogger<KafkaConsumerService> logger,
        EventObservable eventObservable)
    {
        _logger = logger;
        _eventObservable = eventObservable;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _bootstrapServers,
            GroupId = "test-group",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe(_topic);

        _logger.LogInformation("Начало потребления сообщений из Kafka топика: {Topic}", _topic);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var result = consumer.Consume(stoppingToken);

                    if (result?.Message?.Value != null)
                    {
                        _logger.LogDebug("Получено сообщение: {Message}", result.Message.Value);
                        _eventObservable.Notify(result.Message.Value);
                    }
                }
                catch (ConsumeException e)
                {
                    _logger.LogError("Ошибка при потреблении Kafka-сообщения: {Error}", e.Error.Reason);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Ожидаемое завершение при остановке
            _logger.LogInformation("Потребление Kafka остановлено.");
        }
        finally
        {
            consumer.Close();
        }
    }
}