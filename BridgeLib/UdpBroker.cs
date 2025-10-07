using System.Net;
using System.Net.Sockets;

namespace BridgeLib
{
    public class UdpBroker : IDisposable
    {
        private readonly Config _config;
        private readonly object _lock = new object();
        private bool _disposed = false;
        
        private Socket? _clientListenerSocket;
        private Socket? _serverListenerSocket;
        private uint _nextChannelId = 1;
        private readonly Dictionary<uint, MultiplexedChannel> _clientChannels = new Dictionary<uint, MultiplexedChannel>();
        private readonly Dictionary<EndPoint, MultiplexedChannel> _endpointChannels = new Dictionary<EndPoint, MultiplexedChannel>();
        private EndPoint? _serverEndpoint;

        public UdpBroker(Config config)
        {
            _config = config;
        }
        
        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            
            _clientListenerSocket?.Dispose();
            _serverListenerSocket?.Dispose();
            
            List<MultiplexedChannel> channelsToDispose;
            lock (_lock)
            {
                channelsToDispose = _clientChannels.Values.ToList();
                _clientChannels.Clear();
                _endpointChannels.Clear();
            }
            
            // Dispose channels outside the lock
            foreach (var channel in channelsToDispose)
                channel.Dispose();
        }
        
        public async Task StartAsync()
        {
            // Start client listener
            _clientListenerSocket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            _clientListenerSocket.Bind(new IPEndPoint(IPAddress.Any, _config.listeningPort));
            Console.WriteLine($"UDP Broker started - Client port: {_config.listeningPort}, Server port: {_config.remotePort}");
            
            // Start server listener
            _serverListenerSocket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            _serverListenerSocket.Bind(new IPEndPoint(IPAddress.Any, _config.remotePort));
            
            // Start accepting clients and servers
            _ = AcceptClientsAsync();
            _ = AcceptServersAsync();
        }
        
        private async Task AcceptClientsAsync()
        {
            var buffer = new byte[4096];
            while (!_disposed)
            {
                try
                {
                    var receiveResult = await _clientListenerSocket!.ReceiveFromAsync(
                        new ArraySegment<byte>(buffer), 
                        new IPEndPoint(IPAddress.Any, 0));
                    
                    // Create or get channel for this client
                    uint channelId;
                    MultiplexedChannel? channel;
                    lock (_lock)
                    {
                        // Find existing channel by endpoint (O(1) lookup)
                        if (_endpointChannels.TryGetValue(receiveResult.RemoteEndPoint, out channel))
                        {
                            channelId = channel.ChannelId;
                        }
                        else
                        {
                            // Create new channel
                            channelId = _nextChannelId++;
                            channel = new MultiplexedChannel(channelId, null, receiveResult.RemoteEndPoint);
                            _clientChannels[channelId] = channel;
                            _endpointChannels[receiveResult.RemoteEndPoint] = channel;
                            
                            // Start timeout for this channel
                            channel.StartTimeout(_config.channelExpiryTimeout, OnChannelTimeout);
                            
                            Console.WriteLine($"UDP Client connected - Channel {channelId} from {receiveResult.RemoteEndPoint}");
                        }
                    }
                    
                    // Reset timeout on activity
                    lock (_lock)
                    {
                        if (_clientChannels.TryGetValue(channelId, out var updatedChannel))
                        {
                            updatedChannel.StartTimeout(_config.channelExpiryTimeout, OnChannelTimeout);
                        }
                    }
                    
                    // Forward to server
                    await ForwardToServerAsync(channelId, buffer, receiveResult.ReceivedBytes);
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error accepting UDP client: {ex}");
                }
            }
        }
        
        private async Task AcceptServersAsync()
        {
            var buffer = new byte[4096];
            while (!_disposed)
            {
                try
                {
                    var receiveResult = await _serverListenerSocket!.ReceiveFromAsync(
                        new ArraySegment<byte>(buffer), 
                        new IPEndPoint(IPAddress.Any, 0));
                    
                    // Store server endpoint
                    lock (_lock)
                    {
                        if (_serverEndpoint == null || _serverEndpoint != receiveResult.RemoteEndPoint)
                        {
                            _serverEndpoint = receiveResult.RemoteEndPoint;
                            Console.WriteLine($"UDP Server connected from {receiveResult.RemoteEndPoint}");
                        }
                    }
                    
                    // Parse multiplexed message
                    var message = MultiplexedMessage.FromBytes(buffer, 0, receiveResult.ReceivedBytes);
                    if (message != null)
                    {
                        Console.WriteLine($"UDP Broker received MultiplexedMessage for channel {message.ChannelId}");
                        await ForwardToClientAsync(message);
                    }
                    else
                    {
                        Console.WriteLine($"Failed to parse MultiplexedMessage from server");
                    }
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error accepting UDP server: {ex}");
                }
            }
        }
        
        private async Task ForwardToServerAsync(uint channelId, byte[] buffer, int length)
        {
            EndPoint? serverEndpoint;
            lock (_lock)
                serverEndpoint = _serverEndpoint;

            if (serverEndpoint == null)
            {
                Console.WriteLine("No server connected, dropping data");
                return;
            }
            
            try
            {
                var message = new MultiplexedMessage(channelId, buffer, length);
                var messageBytes = message.ToBytes();
                await _serverListenerSocket!.SendToAsync(new ArraySegment<byte>(messageBytes), serverEndpoint);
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
                _clientChannels.TryGetValue(message.ChannelId, out channel);
            }
            
            // If channel doesn't have a client endpoint yet, drop the data
            if (channel?.RemoteEndPoint == null)
            {
                Console.WriteLine($"Channel {message.ChannelId} has no client endpoint yet, dropping data");
                return;
            }
            
            try
            {
                // Send UDP packet to client endpoint
                await _clientListenerSocket!.SendToAsync(
                    new ArraySegment<byte>(message.Data, 0, message.Length), 
                    channel.RemoteEndPoint!);
                
                // Reset timeout on activity
                lock (_lock)
                {
                    if (_clientChannels.TryGetValue(message.ChannelId, out var updatedChannel))
                    {
                        updatedChannel.StartTimeout(_config.channelExpiryTimeout, OnChannelTimeout);
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error forwarding to UDP client channel {message.ChannelId}: {ex}");
            }
        }
        
        private async Task OnChannelTimeout(uint channelId)
        {
            MultiplexedChannel? channelToDispose;
            
            lock (_lock)
            {
                if (_clientChannels.TryGetValue(channelId, out channelToDispose))
                {
                    _clientChannels.Remove(channelId);
                    
                    // Also remove from endpoint dictionary
                    if (channelToDispose.RemoteEndPoint != null)
                    {
                        _endpointChannels.Remove(channelToDispose.RemoteEndPoint);
                    }
                    
                    Console.WriteLine($"UDP Channel {channelId} timed out - removing");
                }
            }
            
            // Dispose outside the lock
            channelToDispose?.Dispose();
        }
    }
}