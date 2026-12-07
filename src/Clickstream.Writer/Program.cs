using Clickstream.Writer;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<WarehouseWriter>();
builder.Build().Run();
