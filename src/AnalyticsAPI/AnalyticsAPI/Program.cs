using Npgsql;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();

var connString = "Host=localhost;Username=postgres;Password=***REMOVED***;Database=ecommerce";

app.MapGet("/revenue", async () =>
{
    await using var conn = new NpgsqlConnection(connString);
    await conn.OpenAsync();

    var cmd = new NpgsqlCommand(
        "SELECT SUM((data->>'amount')::int) FROM orders_raw", conn);

    var result = await cmd.ExecuteScalarAsync();

    return Results.Ok(new { totalRevenue = result });
});

app.Run();