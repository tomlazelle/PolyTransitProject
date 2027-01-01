using Microsoft.Extensions.Logging;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>Collects every log line (at every level) so a test can prove what never reaches the logs.</summary>
internal sealed class CapturingLogs : ILoggerProvider
{
    private readonly object _gate = new();
    private readonly List<string> _lines = [];
    public IReadOnlyList<string> Lines { get { lock (_gate) return [.. _lines]; } }
    public ILogger CreateLogger(string categoryName) => new Sink(this);
    public void Dispose() { }

    private sealed class Sink(CapturingLogs owner) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (owner._gate) owner._lines.Add(formatter(state, exception) + (exception is null ? "" : " " + exception));
        }
    }
}
