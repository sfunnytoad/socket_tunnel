using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace BridgeLib
{
    public class TcpProxiedServer : IDisposable
    {
        private readonly Config _config;
        private bool _disposed = false;
        
        private Socket? _brokerConnection;
        private Aes? _cipher;
        private HashAlgorithm _hasher;
        private MessageTransform? _encryptTransform;
        private MessageTransform? _decryptTransform;
        
        // Channel management
        private readonly object _lock = new object();
        private readonly Dictionary<uint, MultiplexedChannel> _channels = new Dictionary<uint, MultiplexedChannel>();
        private CancellationTokenSource? _helloCts;
        
        // Connection monitoring
        private DateTime _lastHelloReply = DateTime.UtcNow;
        private readonly object _connectionLock = new object();
        
        public TcpProxiedServer(Config config)
        {
            _config = config;

            // Initialize encryption
            _hasher = SHA256.Create();
            {
                var hash = _hasher.ComputeHash(Encoding.UTF8.GetBytes(_config.passphrase!));
                _cipher = Aes.Create();
                _cipher.KeySize = 256;
                _cipher.Key = hash;
                _cipher.IV = new byte[16];
                _cipher.Mode = CipherMode.ECB;
            }
            
            _encryptTransform = new EncryptorCBC(_cipher);
            _decryptTransform = new DecryptorCBC(_cipher);
        }
        
        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            
            _brokerConnection?.Dispose();
            
            _helloCts?.Cancel();
            _helloCts?.Dispose();
            
            lock (_lock)
            {
                foreach (var channel in _channels.Values)
                {
                    channel?.Dispose();
                }
                _channels.Clear();
            }
            
            _encryptTransform?.Dispose();
            _decryptTransform?.Dispose();
            _cipher?.Dispose();
            _hasher.Dispose();
        }
        
        public async Task StartAsync()
        {
            // Start unified connection and monitoring task
            _helloCts = new CancellationTokenSource();
            _ = ConnectionManagerAsync(_helloCts.Token);
        }
        
        private async Task ConnectionManagerAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested && !_disposed)
            {
                try
                {
                    // If we have a connection, check if it's healthy and send hello
                    if (_brokerConnection != null && !_disposed)
                    {
                        // Check if we haven't received a hello reply for 2 periods (60 seconds)
                        bool shouldReconnect = false;
                        lock (_connectionLock)
                        {
                            var timeSinceLastReply = DateTime.UtcNow - _lastHelloReply;
                            if (timeSinceLastReply.TotalSeconds > 60) // 2 * 30 seconds
                            {
                                shouldReconnect = true;
                                Console.WriteLine($"No hello reply received for {timeSinceLastReply.TotalSeconds:F1} seconds - attempting reconnection");
                            }
                        }
                        
                        if (shouldReconnect)
                        {
                            // Dispose old connection
                            var oldConnection = _brokerConnection;
                            _brokerConnection = null;
                            oldConnection?.Dispose();
                        }
                        else
                        {
                            // Send normal hello message
                            var helloMessage = new MultiplexedMessage(0, new byte[] { 0x48, 0x65, 0x6C, 0x6C, 0x6F }, 5); // "Hello"
                            var helloBytes = helloMessage.ToBytes();
                            await _brokerConnection.SendAsync(new ArraySegment<byte>(helloBytes));
                            Console.WriteLine($"TCP Server sent periodic hello message to broker");
                            
                            // Wait for next hello period
                            await Task.Delay(TimeSpan.FromSeconds(30), cancellationToken);
                            continue;
                        }
                    }
                    
                    // No connection or need to reconnect - attempt connection
                    Console.WriteLine($"TCP Server attempting to connect to broker at {_config.brokerHost}:{_config.brokerPort}...");
                    
                    // Create new connection
                    _brokerConnection = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                    await _brokerConnection.ConnectAsync(new IPEndPoint(IPAddress.Parse(_config.brokerHost!), _config.brokerPort));
                    Console.WriteLine($"TCP Server connected to broker at {_config.brokerHost}:{_config.brokerPort}");
                    
                    // Send hello message to establish server connection with broker
                    var initialHelloMessage = new MultiplexedMessage(0, new byte[] { 0x48, 0x65, 0x6C, 0x6C, 0x6F }, 5); // "Hello"
                    var initialHelloBytes = initialHelloMessage.ToBytes();
                    await _brokerConnection.SendAsync(new ArraySegment<byte>(initialHelloBytes));
                    Console.WriteLine($"TCP Server sent hello message to broker");
                    
                    // Update last hello reply time
                    lock (_connectionLock)
                    {
                        _lastHelloReply = DateTime.UtcNow;
                    }
                    
                    // Start processing from broker
                    _ = ProcessFromBrokerAsync();
                    
                    // Wait for next hello period
                    await Task.Delay(TimeSpan.FromSeconds(30), cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error in connection manager: {ex}");
                    
                    // Dispose failed connection
                    _brokerConnection?.Dispose();
                    _brokerConnection = null;
                    
                    // Wait before retrying
                    await Task.Delay(TimeSpan.FromSeconds(5), cancellationToken);
                }
            }
        }
        
        private async Task ProcessFromBrokerAsync()
        {
            var buffer = new byte[4096];
            while (!_disposed)
            {
                try
                {
                    var receivedBytes = await _brokerConnection!.ReceiveAsync(new ArraySegment<byte>(buffer));
                    if (receivedBytes <= 0)
                        break;
                    
                    // Parse multiplexed message from broker
                    var message = MultiplexedMessage.FromBytes(buffer, 0, receivedBytes);
                    if (message != null)
                    {
                        // Check if this is a hello reply (channel 0 with "HelloR" content)
                        if (message.ChannelId == 0 && message.Length == 6)
                        {
                            var replyContent = System.Text.Encoding.UTF8.GetString(message.Data, 0, message.Length);
                            if (replyContent == "HelloR")
                            {
                                lock (_connectionLock)
                                {
                                    _lastHelloReply = DateTime.UtcNow;
                                }
                                Console.WriteLine("TCP Server received hello reply from broker");
                                continue;
                            }
                        }
                        
                        await ProcessDecryptedDataAsync(message);
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error processing from broker: {ex}");
                    break;
                }
            }
        }
        
        private async Task ProcessDecryptedDataAsync(MultiplexedMessage message)
        {
            try
            {
                Console.WriteLine($"TCP Server received {message.Length} bytes from broker for channel {message.ChannelId}");

                // Get or create upstream connection for this channel
                Socket upstreamSocket;
                MultiplexedChannel channel;
                bool isNewChannel = false;
                lock (_lock)
                {
                    if (!_channels.TryGetValue(message.ChannelId, out channel))
                    {
                        // Create new upstream connection for this channel
                        upstreamSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                        upstreamSocket.Connect(new IPEndPoint(IPAddress.Parse(_config.remoteHost!), _config.remotePort));
                        
                        // Create channel for this connection
                        channel = new MultiplexedChannel(message.ChannelId, upstreamSocket, null);
                        channel.StartTimeout(_config.channelExpiryTimeout, OnChannelTimeout);
                        _channels[message.ChannelId] = channel;
                        
                        isNewChannel = true;
                        Console.WriteLine($"TCP Server created upstream connection for channel {message.ChannelId}");
                    }
                    else
                    {
                        upstreamSocket = channel.Socket!;
                    }
                }

                // Spawn task for new channel connection to listen for upstream data
                if (isNewChannel)
                {
                    _ = ProcessChannelUpstreamAsync(channel, upstreamSocket);
                }
                
                // Reset timeout on activity (using the channel we already have)
                channel.StartTimeout(_config.channelExpiryTimeout, OnChannelTimeout);

                // Decrypt the data before sending to upstream
                int start = 0;
                int decryptedLength = message.Length;
                var data = new byte[message.Length];
                Array.Copy(message.Data, 0, data, 0, message.Length);

                _decryptTransform!.transform(data, ref start, ref decryptedLength);

                Console.WriteLine($"TCP Server decrypted {message.Length} bytes to {decryptedLength} bytes");

                // Send decrypted data to upstream using channel-specific connection
                await upstreamSocket.SendAsync(new ArraySegment<byte>(data, start, decryptedLength));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing decrypted data: {ex}");
            }
        }
        
        private async Task ProcessChannelUpstreamAsync(MultiplexedChannel channel, Socket channelSocket)
        {
            var buffer = new byte[4096];
            while (!_disposed)
            {
                try
                {
                    var receivedBytes = await channelSocket.ReceiveAsync(new ArraySegment<byte>(buffer));
                    if (receivedBytes <= 0)
                        break;
                    
                    Console.WriteLine($"TCP Server received upstream data from channel {channel.ChannelId}");
                    
                    // Reset timeout on activity (using the channel we already have)
                    channel.StartTimeout(_config.channelExpiryTimeout, OnChannelTimeout);
                    
                    // Encrypt and send to broker
                    await ProcessPlainDataAsync(buffer, receivedBytes, channel.ChannelId);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error processing upstream data for channel {channel.ChannelId}: {ex}");
                    break;
                }
            }
        }
        
        private async Task ProcessPlainDataAsync(byte[] buffer, int length, uint channelId)
        {
            try
            {
                // Encrypt the data - need space for length header and IV
                int start = 20; // Space for length header (4) + IV (16)
                int encryptedLength = length;
                var data = new byte[buffer.Length + 20]; // Extra space for header and IV
                Array.Copy(buffer, 0, data, start, length);

                _encryptTransform!.transform(data, ref start, ref encryptedLength);

                Console.WriteLine($"TCP Server encrypted {length} bytes to {encryptedLength} bytes");

                // Send encrypted data to broker as MultiplexedMessage
                var message = new MultiplexedMessage(channelId, data, encryptedLength);
                var messageBytes = message.ToBytes();

                await _brokerConnection!.SendAsync(new ArraySegment<byte>(messageBytes));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing plain data: {ex}");
            }
        }
        
        private async Task OnChannelTimeout(uint channelId)
        {
            MultiplexedChannel? channelToDispose = null;
            
            lock (_lock)
            {
                if (_channels.TryGetValue(channelId, out channelToDispose))
                {
                    _channels.Remove(channelId);
                    Console.WriteLine($"TCP Server channel {channelId} timed out - removing");
                }
            }
            
            // Dispose channel outside the lock (this will also dispose the socket)
            channelToDispose?.Dispose();
        }
    }
}