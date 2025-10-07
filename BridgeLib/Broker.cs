using System.Net;
using System.Net.Sockets;

namespace BridgeLib
{
    public class Broker : IDisposable
    {
        private readonly Config _config;
        private Socket? _clientListenerSocket;
        private Socket? _serverListenerSocket;
        private Socket? _serverConnection;
        private readonly Dictionary<uint, MultiplexedChannel> _clientChannels = new();
        private readonly object _lock = new object();
        private uint _nextChannelId = 1;
        private bool _disposed = false;
        
        public Broker(Config config)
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
            
            lock (_lock)
            {
                foreach (var channel in _clientChannels.Values)
                    channel.Dispose();
                _clientChannels.Clear();
            }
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
            
            // Start accepting connections
            _ = AcceptClientsAsync();
            _ = AcceptServersAsync();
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
                    lock (_lock)
                    {
                        _serverConnection?.Dispose();
                        _serverConnection = serverSocket;
                    }
                    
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
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error forwarding to client channel {message.ChannelId}: {ex}");
            }
        }
    }
}

