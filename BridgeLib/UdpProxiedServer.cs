using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace BridgeLib
{
    public class UdpProxiedServer : IDisposable
    {
        private readonly Config _config;
        private bool _disposed = false;
        
        private Socket? _brokerConnection;
        private Aes? _cipher;
        private MessageTransform? _encryptTransform;
        private MessageTransform? _decryptTransform;
        
        // Channel management
        private readonly object _lock = new object();
        private readonly Dictionary<uint, Socket> _channelSockets = new Dictionary<uint, Socket>();

        public UdpProxiedServer(Config config)
        {
            _config = config;
            
            // Setup encryption
            using (var hasher = SHA256.Create())
            {
                var hash = hasher.ComputeHash(Encoding.UTF8.GetBytes(_config.passphrase!));
                _cipher = Aes.Create();
                _cipher.KeySize = 256;
                _cipher.Key = hash;
                _cipher.Mode = CipherMode.CBC;
            }
            
            _encryptTransform = new EncryptorCBC(_cipher);
            _decryptTransform = new DecryptorCBC(_cipher);
        }
        
        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            
            _brokerConnection?.Dispose();
            
            lock (_lock)
            {
                foreach (var socket in _channelSockets.Values)
                {
                    socket?.Dispose();
                }
                _channelSockets.Clear();
            }
            
            _encryptTransform?.Dispose();
            _decryptTransform?.Dispose();
            _cipher?.Dispose();
        }
        
        public async Task StartAsync()
        {
            // Connect to broker
            _brokerConnection = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            _brokerConnection.Bind(new IPEndPoint(IPAddress.Any, 0)); // Bind to ephemeral port
            Console.WriteLine($"UDP Server connected to broker at {_config.brokerHost}:{_config.brokerPort}");
            
            // Send hello message to establish server connection with broker
            var helloMessage = new MultiplexedMessage(0, new byte[] { 0x48, 0x65, 0x6C, 0x6C, 0x6F }, 5); // "Hello"
            var helloBytes = helloMessage.ToBytes();
            await _brokerConnection.SendToAsync(new ArraySegment<byte>(helloBytes), 
                new IPEndPoint(IPAddress.Parse(_config.brokerHost!), _config.brokerPort));
            Console.WriteLine($"UDP Server sent hello message to broker");

            // Start processing from broker
            _ = ProcessFromBrokerAsync();
        }
        
        private async Task ProcessFromBrokerAsync()
        {
            var buffer = new byte[4096];
            while (!_disposed)
            {
                try
                {
                    var receiveResult = await _brokerConnection!.ReceiveFromAsync(
                        new ArraySegment<byte>(buffer), 
                        new IPEndPoint(IPAddress.Any, 0));
                    
                    // Parse multiplexed message
                    var message = MultiplexedMessage.FromBytes(buffer, 0, receiveResult.ReceivedBytes);
                    if (message != null)
                    {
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

                Console.WriteLine($"UDP Server encrypted {length} bytes to {encryptedLength} bytes");

                // Send encrypted data to broker as MultiplexedMessage
                var message = new MultiplexedMessage(channelId, data, encryptedLength);
                var messageBytes = message.ToBytes();

                await _brokerConnection!.SendToAsync(new ArraySegment<byte>(messageBytes), 
                    new IPEndPoint(IPAddress.Parse(_config.brokerHost!), _config.brokerPort));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing plain data: {ex}");
            }
        }
        
        private async Task ProcessDecryptedDataAsync(MultiplexedMessage message)
        {
            try
            {
                Console.WriteLine($"UDP Server received {message.Length} bytes from broker for channel {message.ChannelId}");

                // Get or create upstream socket for this channel
                Socket upstreamSocket;
                bool isNewChannel = false;
                lock (_lock)
                {
                    if (!_channelSockets.TryGetValue(message.ChannelId, out upstreamSocket))
                    {
                        // Create new upstream socket for this channel
                        upstreamSocket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
                        upstreamSocket.Bind(new IPEndPoint(IPAddress.Any, 0)); // Bind to ephemeral port
                        _channelSockets[message.ChannelId] = upstreamSocket;
                        isNewChannel = true;
                        Console.WriteLine($"UDP Server created upstream socket for channel {message.ChannelId}");
                    }
                }

                // Spawn task for new channel socket to listen for upstream data
                if (isNewChannel)
                {
                    _ = ProcessChannelUpstreamAsync(message.ChannelId, upstreamSocket);
                }

                // Decrypt the data before sending to upstream
                int start = 0;
                int decryptedLength = message.Length;
                var data = new byte[message.Length];
                Array.Copy(message.Data, 0, data, 0, message.Length);

                _decryptTransform!.transform(data, ref start, ref decryptedLength);

                Console.WriteLine($"UDP Server decrypted {message.Length} bytes to {decryptedLength} bytes");

                // Send decrypted data to upstream using channel-specific socket
                await upstreamSocket.SendToAsync(new ArraySegment<byte>(data, start, decryptedLength),
                    new IPEndPoint(IPAddress.Parse(_config.remoteHost!), _config.remotePort));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing decrypted data: {ex}");
            }
        }

        private async Task ProcessChannelUpstreamAsync(uint channelId, Socket channelSocket)
        {
            var buffer = new byte[4096];
            while (!_disposed)
            {
                try
                {
                    var receiveResult = await channelSocket.ReceiveFromAsync(
                        new ArraySegment<byte>(buffer), 
                        new IPEndPoint(IPAddress.Any, 0));
                    
                    Console.WriteLine($"UDP Server received upstream data from channel {channelId}");
                    
                    // Encrypt and send to broker
                    await ProcessPlainDataAsync(buffer, receiveResult.ReceivedBytes, channelId);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error processing upstream data for channel {channelId}: {ex}");
                    break;
                }
            }
        }
    }
}
