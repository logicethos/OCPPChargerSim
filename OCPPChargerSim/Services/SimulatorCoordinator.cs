using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging;
using OcppSimulator;
using OcppWeb.Hubs;

namespace OcppWeb.Services;

public sealed class SimulatorCoordinator
{
    private readonly SimulatorState _state;
    private readonly ILogger<SimulatorCoordinator> _logger;
    private readonly IHubContext<SimulatorHub, ISimulatorClient> _hubContext;
    private readonly object _lock = new();
    private ChargerClient? _client;
    private DualLogger? _dualLogger;
    private bool _manualStopRequested;
    private TaskCompletionSource<bool> _resumeTcs = CreateResumeTcs();

    public SimulatorCoordinator(SimulatorState state, ILogger<SimulatorCoordinator> logger, IHubContext<SimulatorHub, ISimulatorClient> hubContext)
    {
        _state = state ?? throw new ArgumentNullException(nameof(state));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _hubContext = hubContext ?? throw new ArgumentNullException(nameof(hubContext));
    }

    public SimulatorState State => _state;

    public void Attach(ChargerClient client, DualLogger logger)
    {
        if (client is null)
        {
            throw new ArgumentNullException(nameof(client));
        }

        if (logger is null)
        {
            throw new ArgumentNullException(nameof(logger));
        }

        lock (_lock)
        {
            _client = client;
            _dualLogger = logger;
        }
    }

    public ChargerClient? GetClient()
    {
        lock (_lock)
        {
            return _client;
        }
    }

    public DualLogger? GetLogger()
    {
        lock (_lock)
        {
            return _dualLogger;
        }
    }

    public bool ManualStopRequested
    {
        get
        {
            lock (_lock)
            {
                return _manualStopRequested;
            }
        }
    }

    public Task WaitForManualResumeAsync(CancellationToken cancellationToken)
    {
        TaskCompletionSource<bool> waiter;
        lock (_lock)
        {
            if (!_manualStopRequested)
            {
                return Task.CompletedTask;
            }

            waiter = _resumeTcs;
        }

#if NET6_0_OR_GREATER
        return waiter.Task.WaitAsync(cancellationToken);
#else
        if (!cancellationToken.CanBeCanceled)
        {
            return waiter.Task;
        }

        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var registration = cancellationToken.Register(() => tcs.TrySetCanceled(cancellationToken));
        waiter.Task.ContinueWith(t =>
        {
            registration.Dispose();
            if (t.IsCanceled)
            {
                tcs.TrySetCanceled();
            }
            else if (t.IsFaulted)
            {
                tcs.TrySetException(t.Exception!);
            }
            else
            {
                tcs.TrySetResult(true);
            }
        }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return tcs.Task;
#endif
    }

    public void ClearManualStop()
    {
        TaskCompletionSource<bool>? toComplete = null;
        lock (_lock)
        {
            if (!_manualStopRequested)
            {
                return;
            }

            _manualStopRequested = false;
            toComplete = _resumeTcs;
            _resumeTcs = CreateResumeTcs();
        }

        toComplete?.TrySetResult(true);
    }

    public async Task SendManualStatusAsync(string status, CancellationToken cancellationToken)
    {
        try
        {
            var client = EnsureClient();
            await client.SendManualStatusAsync(status, cancellationToken).ConfigureAwait(false);

            if (string.Equals(status, "Charging", StringComparison.OrdinalIgnoreCase))
            {
                await client.StartManualSimulationAsync(cancellationToken).ConfigureAwait(false);
            }
            else if (string.Equals(status, "Available", StringComparison.OrdinalIgnoreCase) ||
                     string.Equals(status, "Unavailable", StringComparison.OrdinalIgnoreCase) ||
                     string.Equals(status, "SuspendedEV", StringComparison.OrdinalIgnoreCase))
            {
                await client.StopManualSimulationAsync().ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to send manual status '{Status}'", status);
            throw;
        }
    }

    public void SetLocalConfiguration(string key, string value)
    {
        try
        {
            var client = EnsureClient();
            client.SetLocalConfiguration(key, value);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to set local configuration {Key}", key);
            throw;
        }
    }

    public async Task SendHeartbeatAsync(CancellationToken cancellationToken)
    {
        try
        {
            var client = EnsureClient();
            await client.SendHeartbeatAsync(cancellationToken, ignoreDisabled: true).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to send heartbeat");
            throw;
        }
    }

    public async Task CloseConnectionAsync(CancellationToken cancellationToken)
    {
        try
        {
            RequestManualStop();
            var client = EnsureClient();
            await client.CloseAsync(cancellationToken).ConfigureAwait(false);
            _state.SetVehicleState("Disconnected");
            _ = _hubContext.Clients.All.VehicleStateChanged("Disconnected");
        }
        catch (Exception ex)
        {
            ClearManualStop();
            _logger.LogError(ex, "Failed to close WebSocket connection");
            throw;
        }
    }

    public void SetLoggingEnabled(bool enabled)
    {
        try
        {
            var logger = EnsureLogger();
            logger.SetFileLoggingEnabled(enabled);
            _state.SetLoggingEnabled(enabled);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to update logging state");
            throw;
        }
    }

    private ChargerClient EnsureClient()
    {
        var client = GetClient();
        if (client is null)
        {
            throw new InvalidOperationException("Simulator client is not initialized yet.");
        }

        return client;
    }

    private DualLogger EnsureLogger()
    {
        var logger = GetLogger();
        if (logger is null)
        {
            throw new InvalidOperationException("Logger is not initialized yet.");
        }

        return logger;
    }

    private void RequestManualStop()
    {
        lock (_lock)
        {
            if (_manualStopRequested)
            {
                return;
            }

            _manualStopRequested = true;
            _resumeTcs = CreateResumeTcs();
        }
    }

    private static TaskCompletionSource<bool> CreateResumeTcs()
    {
        return new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
