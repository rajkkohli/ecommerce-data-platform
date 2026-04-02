using Confluent.Kafka;
using Npgsql;
using Microsoft.Extensions.Hosting;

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
        consumer.Subscribe("orders_v2");

        var connString = "Host=localhost;Username=postgres;Password=***REMOVED***;Database=ecommerce";

        using var conn = new NpgsqlConnection(connString);
        await conn.OpenAsync();

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);

            Console.WriteLine($"Consumed: {result.Message.Value}");

           try
            {
                var cmd = new NpgsqlCommand(
                    "INSERT INTO orders_raw(data) VALUES(@data::jsonb)", conn);

                cmd.Parameters.AddWithValue("data", result.Message.Value);

                await cmd.ExecuteNonQueryAsync();
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error: {ex.Message} | Skipped: {result.Message.Value}");
            }
                    // await cmd.ExecuteNonQueryAsync();
                
        }
    }
}