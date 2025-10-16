using System;
using System.Buffers;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging;
using OcppWeb.Hubs;

namespace OcppWeb.Services;

public sealed class ProxyService
{
    private const int BufferSize = 4096;
    private const int MaxLoggedPayloadLength = 2048;

    private readonly SimulatorConfigurationProvider _configurationProvider;
    private readonly SimulatorState _state;
    private readonly ILogger<ProxyService> _logger;
    private readonly IHubContext<SimulatorHub, ISimulatorClient> _hubContext;
    private readonly SemaphoreSlim _sessionLock = new(1, 1);

    public ProxyService(
        SimulatorConfigurationProvider configurationProvider,
        SimulatorState state,
        ILogger<ProxyService> logger,
        IHubContext<SimulatorHub, ISimulatorClient> hubContext)
    {
        _configurationProvider = configurationProvider ?? throw new ArgumentNullException(nameof(configurationProvider));
        _state = state ?? throw new ArgumentNullException(nameof(state));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _hubContext = hubContext ?? throw new ArgumentNullException(nameof(hubContext));
    }

    public async Task HandleAsync(HttpContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (!_configurationProvider.HasValidConfiguration)
        {
            context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            await context.Response.WriteAsync("Proxy configuration is incomplete.", context.RequestAborted).ConfigureAwait(false);
            return;
        }

        if (!await _sessionLock.WaitAsync(TimeSpan.Zero, context.RequestAborted).ConfigureAwait(false))
        {
            context.Response.StatusCode = StatusCodes.Status409Conflict;
            await context.Response.WriteAsync("Another charger is already connected.", context.RequestAborted).ConfigureAwait(false);
            return;
        }

        try
        {
            await RunSessionAsync(context).ConfigureAwait(false);
        }
        finally
        {
            _sessionLock.Release();
        }
    }

    private async Task RunSessionAsync(HttpContext context)
    {
        var snapshot = _configurationProvider.Snapshot;
        var options = snapshot.Options;

        if (string.IsNullOrWhiteSpace(options.Url) || string.IsNullOrWhiteSpace(options.Identity) || string.IsNullOrWhiteSpace(options.AuthKey))
        {
            context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            await context.Response.WriteAsync("Proxy requires a valid simulator configuration.", context.RequestAborted).ConfigureAwait(false);
            return;
        }

        var requestedProtocol = context.WebSockets.WebSocketRequestedProtocols.Contains("ocpp1.6")
            ? "ocpp1.6"
            : null;

        using var chargerSocket = requestedProtocol is not null
            ? await context.WebSockets.AcceptWebSocketAsync(requestedProtocol).ConfigureAwait(false)
            : await context.WebSockets.AcceptWebSocketAsync().ConfigureAwait(false);

        ClientWebSocket? serverSocket = null;
        var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted);

        try
        {
            serverSocket = await ConnectToServerAsync(options, linkedCts.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to connect to OCPP server for proxy session.");
            LogProx($"Failed to connect to OCPP server: {ex.Message}");
            await CloseQuietlyAsync(chargerSocket, WebSocketCloseStatus.InternalServerError, "Proxy connection failed", linkedCts.Token).ConfigureAwait(false);
            return;
        }

        LogProx("Proxy session established");

        try
        {
            var pumpTasks = new[]
            {
                PumpAsync(chargerSocket, serverSocket, linkedCts, fromCharger: true),
                PumpAsync(serverSocket, chargerSocket, linkedCts, fromCharger: false),
            };

            var completed = await Task.WhenAny(pumpTasks).ConfigureAwait(false);

            if (completed is { IsFaulted: true, Exception: not null })
            {
                linkedCts.Cancel();
                _logger.LogError(completed.Exception, "Proxy pump terminated with error.");
            }

            linkedCts.Cancel();

            try
            {
                await Task.WhenAll(pumpTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }
        finally
        {
            await CloseQuietlyAsync(chargerSocket, WebSocketCloseStatus.NormalClosure, "Proxy closed", CancellationToken.None).ConfigureAwait(false);
            if (serverSocket is not null)
            {
                await CloseQuietlyAsync(serverSocket, WebSocketCloseStatus.NormalClosure, "Proxy closed", CancellationToken.None).ConfigureAwait(false);
                serverSocket.Dispose();
            }

            linkedCts.Dispose();
            LogProx("Proxy session ended");
        }
    }

    private async Task<ClientWebSocket> ConnectToServerAsync(SimulatorOptions options, CancellationToken cancellationToken)
    {
        var client = new ClientWebSocket
        {
            Options =
            {
                KeepAliveInterval = TimeSpan.FromSeconds(30),
            },
        };

        client.Options.AddSubProtocol("ocpp1.6");

        var credentialBytes = Encoding.UTF8.GetBytes($"{options.Identity}:{options.AuthKey}");
        client.Options.SetRequestHeader("Authorization", $"Basic {Convert.ToBase64String(credentialBytes)}");
        client.Options.SetRequestHeader("chargePointIdentity", options.Identity);

        var targetUri = OcppEndpointHelper.EnsureChargeBoxIdentity(options.Url!, options.Identity);
        await client.ConnectAsync(targetUri, cancellationToken).ConfigureAwait(false);

        return client;
    }

    private async Task PumpAsync(WebSocket source, WebSocket destination, CancellationTokenSource cancellationSource, bool fromCharger)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(BufferSize);
        var bootNotificationLogged = false;

        try
        {
            while (!cancellationSource.Token.IsCancellationRequested)
            {
                var payload = await ReceiveTextAsync(source, buffer, cancellationSource.Token).ConfigureAwait(false);
                if (payload is null)
                {
                    LogProx(fromCharger ? "EV charger disconnected" : "OCPP server closed connection");
                    await CloseQuietlyAsync(destination, WebSocketCloseStatus.NormalClosure, "Proxy closing", cancellationSource.Token).ConfigureAwait(false);
                    break;
                }

                if (fromCharger && !bootNotificationLogged && IsBootNotification(payload))
                {
                    bootNotificationLogged = true;
                    LogProx("BootNotification detected from proxy client");
                }

                LogProx(fromCharger ? $"EV->CS {payload}" : $"CS->EV {payload}");

                if (destination.State is not (WebSocketState.Open or WebSocketState.CloseReceived))
                {
                    break;
                }

                var bytes = Encoding.UTF8.GetBytes(payload);
                await destination.SendAsync(bytes, WebSocketMessageType.Text, true, cancellationSource.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationSource.IsCancellationRequested)
        {
        }
        catch (WebSocketException ex)
        {
            _logger.LogWarning(ex, "Proxy WebSocket pump encountered an error.");
            LogProx($"Proxy disconnected due to WebSocket error: {ex.Message}");
            cancellationSource.Cancel();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Proxy WebSocket pump failed unexpectedly.");
            LogProx($"Proxy disconnected unexpectedly: {ex.Message}");
            cancellationSource.Cancel();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static async Task<string?> ReceiveTextAsync(WebSocket socket, byte[] buffer, CancellationToken cancellationToken)
    {
        var writer = new ArrayBufferWriter<byte>();

        while (true)
        {
            var result = await socket.ReceiveAsync(new ArraySegment<byte>(buffer), cancellationToken).ConfigureAwait(false);

            if (result.MessageType == WebSocketMessageType.Close)
            {
                return null;
            }

            if (result.MessageType != WebSocketMessageType.Text)
            {
                continue;
            }

            writer.Write(buffer.AsSpan(0, result.Count));

            if (!result.EndOfMessage)
            {
                continue;
            }

            return Encoding.UTF8.GetString(writer.WrittenSpan);
        }
    }

    private static async Task CloseQuietlyAsync(WebSocket socket, WebSocketCloseStatus status, string description, CancellationToken cancellationToken)
    {
        try
        {
            if (socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
            {
                await socket.CloseAsync(status, description, cancellationToken).ConfigureAwait(false);
            }
        }
        catch
        {
        }
    }

    private bool IsBootNotification(string message)
    {
        try
        {
            using var document = JsonDocument.Parse(message);
            var root = document.RootElement;

            if (root.ValueKind != JsonValueKind.Array || root.GetArrayLength() < 3)
            {
                return false;
            }

            if (root[0].ValueKind != JsonValueKind.Number || root[0].GetInt32() != 2)
            {
                return false;
            }

            return string.Equals(root[2].GetString(), "BootNotification", StringComparison.OrdinalIgnoreCase);
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private void LogProx(string message)
    {
        var clipped = message.Length > MaxLoggedPayloadLength
            ? message[..MaxLoggedPayloadLength] + "…"
            : message;

        var formatted = $"{DateTimeOffset.Now:yyyy-MM-dd HH:mm:ss.fff} - PROX {clipped}";
        _state.AddLog(formatted);
        _logger.LogInformation("PROX {Message}", clipped);
        _ = _hubContext.Clients.All.LogAdded(formatted);
    }
}
