using System.Net;
using System.Net.Sockets;

namespace BridgeLib
{
    public class TcpBroker : IDisposable
    {
        private readonly Config _config;
        private Socket? _clientListenerSocket;
        private Socket? _serverListenerSocket;
        private Socket? _serverConnection;
        private readonly Dictionary<uint, MultiplexedChannel> _clientChannels = new();
        private readonly object _lock = new object();
        private uint _nextChannelId = 1;
        private bool _disposed = false;
        private CancellationTokenSource? _timeoutCts;
        
        public TcpBroker(Config config)
        {
            _config = config;
        }
        
        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            
            _clientListenerSocket?.Dispose();
            _serverListenerSocket?.Dispose();
            _serverConnection?.Dispose();
            
            _timeoutCts?.Cancel();
            _timeoutCts?.Dispose();
            
            List<MultiplexedChannel> channelsToDispose;
            lock (_lock)
            {
                channelsToDispose = _clientChannels.Values.ToList();
                _clientChannels.Clear();
            }
            
            // Dispose channels outside the lock
            foreach (var channel in channelsToDispose)
                channel.Dispose();
        }
        
        public async Task StartAsync()
        {
            // Start client listener
            _clientListenerSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            _clientListenerSocket.Bind(new IPEndPoint(IPAddress.Any, _config.listeningPort));
            _clientListenerSocket.Listen();
            
            // Start server listener
            _serverListenerSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            _serverListenerSocket.Bind(new IPEndPoint(IPAddress.Any, _config.remotePort));
            _serverListenerSocket.Listen();
            
            Console.WriteLine($"Broker started - Client port: {_config.listeningPort}, Server port: {_config.remotePort}");
            
            // Start timeout cleanup task
            _timeoutCts = new CancellationTokenSource();
            _ = TimeoutCleanupAsync(_timeoutCts.Token);
            
            // Start accepting connections
            _ = AcceptClientsAsync();
            _ = AcceptServersAsync();
        }
        
        private async Task TimeoutCleanupAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested && !_disposed)
            {
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(30), cancellationToken); // Check every 30 seconds
                    
                    var timeoutThreshold = DateTime.UtcNow.AddMilliseconds(-_config.channelExpiryTimeout);
                    var channelsToRemove = new List<uint>();
                    var channelsToDispose = new List<MultiplexedChannel>();
                    
                    lock (_lock)
                    {
                        foreach (var kvp in _clientChannels)
                        {
                            if (kvp.Value.LastActivity < timeoutThreshold)
                            {
                                channelsToRemove.Add(kvp.Key);
                            }
                        }
                        
                        // Collect channels to remove
                        foreach (var channelId in channelsToRemove)
                        {
                            if (_clientChannels.TryGetValue(channelId, out var channel))
                            {
                                Console.WriteLine($"Channel {channelId} timed out - removing");
                                channelsToDispose.Add(channel);
                                _clientChannels.Remove(channelId);
                            }
                        }
                    }
                    
                    // Dispose channels outside the lock
                    foreach (var channel in channelsToDispose)
                    {
                        channel.Dispose();
                    }
                    
                    if (channelsToRemove.Count > 0)
                    {
                        Console.WriteLine($"Cleaned up {channelsToRemove.Count} timed out channels");
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error in timeout cleanup: {ex}");
                }
            }
        }
        
        private async Task AcceptClientsAsync()
        {
            while (!_disposed)
            {
                try
                {
                    var clientSocket = await _clientListenerSocket!.AcceptAsync();
                    _ = HandleClientAsync(clientSocket);
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error accepting client: {ex}");
                }
            }
        }
        
        private async Task AcceptServersAsync()
        {
            while (!_disposed)
            {
                try
                {
                    var serverSocket = await _serverListenerSocket!.AcceptAsync();
                    
                    // Disconnect existing server if any
                    Socket? oldServerConnection;
                    lock (_lock)
                    {
                        oldServerConnection = _serverConnection;
                        _serverConnection = serverSocket;
                    }
                    
                    // Dispose old connection outside the lock
                    oldServerConnection?.Dispose();
                    
                    Console.WriteLine($"Server connected from {serverSocket.RemoteEndPoint}");
                    _ = HandleServerAsync(serverSocket);
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error accepting server: {ex}");
                }
            }
        }
        
        private async Task HandleClientAsync(Socket clientSocket)
        {
            uint channelId;
            lock (_lock)
            {
                channelId = _nextChannelId++;
                var channel = new MultiplexedChannel(channelId, clientSocket, clientSocket.RemoteEndPoint!);
                _clientChannels[channelId] = channel;
            }
            
            Console.WriteLine($"Client connected - Channel {channelId} from {clientSocket.RemoteEndPoint}");
            
            try
            {
                var buffer = new byte[4096];
                while (!_disposed)
                {
                    var receivedBytes = await clientSocket.ReceiveAsync(new ArraySegment<byte>(buffer));
                    if (receivedBytes <= 0)
                        break;
                    
                    // Update channel activity
                    lock (_lock)
                    {
                        if (_clientChannels.TryGetValue(channelId, out var channel))
                        {
                            channel.UpdateActivity();
                        }
                    }
                    
                    // Forward to server
                    await ForwardToServerAsync(channelId, buffer, receivedBytes);
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error handling client channel {channelId}: {ex}");
            }
            finally
            {
                lock (_lock)
                {
                    _clientChannels.Remove(channelId);
                }
                clientSocket.Dispose();
                Console.WriteLine($"Client disconnected - Channel {channelId}");
            }
        }
        
        private async Task HandleServerAsync(Socket serverSocket)
        {
            try
            {
                var buffer = new byte[4096];
                while (!_disposed)
                {
                    var receivedBytes = await serverSocket.ReceiveAsync(new ArraySegment<byte>(buffer));
                    if (receivedBytes <= 0)
                        break;
                    
                    // Parse multiplexed message
                    var message = MultiplexedMessage.FromBytes(buffer, 0, receivedBytes);
                    if (message != null)
                    {
                        // Check if this is a hello message (channel 0 with "Hello" content)
                        if (message.ChannelId == 0 && message.Length == 5)
                        {
                            var helloContent = System.Text.Encoding.UTF8.GetString(message.Data, 0, message.Length);
                            if (helloContent == "Hello")
                            {
                                // Reply with hello acknowledgment
                                var helloReply = new MultiplexedMessage(0, new byte[] { 0x48, 0x65, 0x6C, 0x6C, 0x6F, 0x52 }, 6); // "HelloR"
                                var replyBytes = helloReply.ToBytes();
                                await serverSocket.SendAsync(new ArraySegment<byte>(replyBytes));
                                Console.WriteLine("TCP Broker replied to hello message from server");
                                continue;
                            }
                        }
                        
                        await ForwardToClientAsync(message);
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error handling server: {ex}");
            }
            finally
            {
                lock (_lock)
                {
                    if (_serverConnection == serverSocket)
                        _serverConnection = null;
                }
                serverSocket.Dispose();
                Console.WriteLine("Server disconnected");
            }
        }
        
        private async Task ForwardToServerAsync(uint channelId, byte[] data, int length)
        {
            lock (_lock)
            {
                if (_serverConnection == null)
                {
                    Console.WriteLine($"No server connected, dropping data for channel {channelId}");
                    return;
                }
            }
            
            var message = new MultiplexedMessage(channelId, data, length);
            var messageBytes = message.ToBytes();
            
            try
            {
                await _serverConnection!.SendAsync(new ArraySegment<byte>(messageBytes));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error forwarding to server: {ex}");
            }
        }
        
        private async Task ForwardToClientAsync(MultiplexedMessage message)
        {
            MultiplexedChannel? channel;
            lock (_lock)
            {
                if (!_clientChannels.TryGetValue(message.ChannelId, out channel))
                {
                    Console.WriteLine($"Channel {message.ChannelId} not found, dropping data");
                    return;
                }
            }
            
            try
            {
                await channel.Socket!.SendAsync(new ArraySegment<byte>(message.Data, 0, message.Length));
                
                // Update channel activity
                lock (_lock)
                {
                    if (_clientChannels.TryGetValue(message.ChannelId, out var updatedChannel))
                    {
                        updatedChannel.UpdateActivity();
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error forwarding to client channel {message.ChannelId}: {ex}");
            }
        }
    }
}

