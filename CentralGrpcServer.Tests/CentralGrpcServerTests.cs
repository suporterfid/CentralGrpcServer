using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Grpc.Core;
using Grpc.Core.Testing;
using GrpcEventService;
using Microsoft.Extensions.Logging;
using Xunit;

namespace CentralGrpcServer.Tests
{
    public class CentralGrpcServerTests
    {
        [Fact]
        public async Task Publish_WithValidRequest_ReturnsSuccessReplyAndLogsEvent()
        {
            var logger = new TestLogger<GrpcEventService.CentralGrpcServer>();
            var service = new GrpcEventService.CentralGrpcServer(logger);
            var request = new EventRequest
            {
                EventType = "status",
                PayloadJson = "{\"state\":\"ok\"}"
            };

            var reply = await service.Publish(request, CreateTestServerCallContext());

            Assert.Equal("Success", reply.Status);
            Assert.Equal("Event status received successfully.", reply.Message);
            Assert.Contains(logger.Messages, message => message.Contains("status", StringComparison.Ordinal));
            Assert.Contains(logger.Messages, message => message.Contains("{\"state\":\"ok\"}", StringComparison.Ordinal));
        }

        [Fact]
        public async Task Publish_WithNullRequest_ThrowsArgumentNullException()
        {
            var logger = new TestLogger<GrpcEventService.CentralGrpcServer>();
            var service = new GrpcEventService.CentralGrpcServer(logger);

            await Assert.ThrowsAsync<ArgumentNullException>(() => service.Publish(null!, CreateTestServerCallContext()));
        }

        private static ServerCallContext CreateTestServerCallContext()
        {
            return TestServerCallContext.Create(
                method: "Publish",
                host: null,
                deadline: DateTime.UtcNow.AddMinutes(1),
                requestHeaders: new Metadata(),
                cancellationToken: CancellationToken.None,
                peer: "127.0.0.1",
                authContext: null,
                contextPropagationToken: null,
                writeHeadersFunc: metadata => Task.CompletedTask,
                writeOptionsGetter: () => new WriteOptions(),
                writeOptionsSetter: _ => { });
        }
    }

    internal sealed class TestLogger<T> : ILogger<T>
    {
        private sealed class NullScope : IDisposable
        {
            public static NullScope Instance { get; } = new NullScope();
            public void Dispose()
            {
            }
        }

        private readonly object _sync = new();
        private readonly System.Collections.Generic.List<string> _messages = new();

        public System.Collections.Generic.IReadOnlyList<string> Messages
        {
            get
            {
                lock (_sync)
                {
                    return _messages.ToList();
                }
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull
        {
            return NullScope.Instance;
        }

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (formatter == null)
            {
                throw new ArgumentNullException(nameof(formatter));
            }

            var message = formatter(state, exception);
            lock (_sync)
            {
                _messages.Add(message);
            }
        }
    }
}
