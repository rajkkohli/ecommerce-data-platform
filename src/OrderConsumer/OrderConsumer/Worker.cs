using Confluent.Kafka;
using Npgsql;
using Microsoft.Extensions.Hosting;
using System.Text.Json;
public class Worker : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "order-consumer-group",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe("orders");

        var connString = "Host=localhost;Username=postgres;Password=***REMOVED***;Database=ecommerce";

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);

            Console.WriteLine($"Consumed: {result.Message.Value}");

            using var conn = new NpgsqlConnection(connString);
            await conn.OpenAsync();

            var cmd = new NpgsqlCommand(
                "INSERT INTO orders_raw(data) VALUES(@data::jsonb)", conn);

            var json = JsonSerializer.Serialize(new
            {
                message = result.Message.Value,
                consumedAt = DateTime.UtcNow
            });

            cmd.Parameters.AddWithValue("data", NpgsqlTypes.NpgsqlDbType.Jsonb, json);

            await cmd.ExecuteNonQueryAsync();
        }
    }
}