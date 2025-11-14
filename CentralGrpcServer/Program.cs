using GrpcEventService;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddGrpc();

var app = builder.Build();

app.MapGrpcService<CentralGrpcServer>();
app.MapGet("/", () => "gRPC Central Server is running...");

app.Run();
