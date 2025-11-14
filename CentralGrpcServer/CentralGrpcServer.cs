using Grpc.Core;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Concurrent;
using System.Threading.Tasks;

namespace GrpcEventService
{
    public class CentralGrpcServer : GrpcEventService.GrpcEventServiceBase
    {
        private readonly ILogger<CentralGrpcServer> _logger;
        private readonly ConcurrentDictionary<string, IServerStreamWriter<CommandMessage>> _clientStreams = new();

        public CentralGrpcServer(ILogger<CentralGrpcServer> logger)
        {
            _logger = logger;
        }

        public override Task<PublishReply> Publish(EventRequest request, ServerCallContext context)
        {
            if (request is null)
            {
                throw new ArgumentNullException(nameof(request));
            }

            var eventType = string.IsNullOrWhiteSpace(request.EventType) ? "unknown" : request.EventType;
            var payload = request.PayloadJson ?? string.Empty;

            _logger.LogInformation("Received event {EventType} with payload: {Payload}", eventType, payload);

            var reply = new PublishReply
            {
                Status = "Success",
                Message = $"Event {eventType} received successfully."
            };

            return Task.FromResult(reply);
        }

        public override async Task CommandStream(IAsyncStreamReader<CommandMessage> requestStream, IServerStreamWriter<CommandMessage> responseStream, ServerCallContext context)
        {
            string deviceId = "";

            try
            {
                await foreach (var message in requestStream.ReadAllAsync())
                {
                    if (!string.IsNullOrEmpty(message.DeviceId) && message.CommandType == "register")
                    {
                        deviceId = message.DeviceId;
                        _clientStreams[deviceId] = responseStream;
                        _logger.LogInformation($"Device {deviceId} registered for commands.");
                    }
                    else if (!string.IsNullOrEmpty(message.Response))
                    {
                        _logger.LogInformation($"Response from {deviceId}: {message.Response}");
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"Stream for device {deviceId} ended with error.");
            }
            finally
            {
                if (!string.IsNullOrEmpty(deviceId))
                {
                    _clientStreams.TryRemove(deviceId, out _);
                    _logger.LogInformation($"Device {deviceId} disconnected.");
                }
            }
        }

        // Method to send command to a specific device
        public async Task SendCommandToDevice(string deviceId, string commandType, string payloadJson)
        {
            if (_clientStreams.TryGetValue(deviceId, out var stream))
            {
                try
                {
                    await stream.WriteAsync(new CommandMessage
                    {
                        DeviceId = deviceId,
                        CommandType = commandType,
                        PayloadJson = payloadJson
                    });
                    _logger.LogInformation($"Command {commandType} sent to {deviceId}.");
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, $"Failed to send command to {deviceId}.");
                }
            }
            else
            {
                _logger.LogWarning($"Device {deviceId} is not connected.");
            }
        }
    }
}
