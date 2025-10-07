using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace BridgeLib
{
    public class TcpProxiedServer : IDisposable
    {
        private readonly Config _config;
        private Socket? _brokerConnection;
        private Socket? _upstreamSocket;
        private Aes? _cipher;
        private MessageTransform? _encryptTransform;
        private MessageTransform? _decryptTransform;
        private readonly object _lock = new object();
        private bool _disposed = false;
        
        public TcpProxiedServer(Config config)
        {
            _config = config;
            
            // Initialize encryption
            using (var hasher = SHA256.Create())
            {
                var hash = hasher.ComputeHash(Encoding.UTF8.GetBytes(_config.passphrase!));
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
            _upstreamSocket?.Dispose();
            _encryptTransform?.Dispose();
            _decryptTransform?.Dispose();
            _cipher?.Dispose();
        }
        
        public async Task StartAsync()
        {
            // Connect to broker
            _brokerConnection = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await _brokerConnection.ConnectAsync(new IPEndPoint(IPAddress.Parse(_config.remoteHost!), _config.remotePort));
            Console.WriteLine($"Server connected to broker at {_config.remoteHost}:{_config.remotePort}");
            
            // Listen for upstream connections
            var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            listener.Bind(new IPEndPoint(IPAddress.Any, _config.listeningPort));
            listener.Listen();
            Console.WriteLine($"Server listening for upstream connections on port {_config.listeningPort}");
            
            // Accept upstream connection in background
            _ = Task.Run(async () =>
            {
                _upstreamSocket = await listener.AcceptAsync();
                Console.WriteLine($"Server accepted upstream connection");
                listener.Dispose();
                
                // Start processing after upstream connects
                _ = ProcessFromBrokerAsync();
                _ = ProcessToBrokerAsync();
            });
        }
        
        private async Task ProcessFromBrokerAsync()
        {
            var buffer = new byte[4096];
            
            try
            {
                while (!_disposed)
                {
                    var receivedBytes = await _brokerConnection!.ReceiveAsync(new ArraySegment<byte>(buffer));
                    if (receivedBytes <= 0)
                        break;
                    
                    // Parse multiplexed message from broker
                    var message = MultiplexedMessage.FromBytes(buffer, 0, receivedBytes);
                    if (message != null)
                    {
                        await ProcessDecryptedDataAsync(message);
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing from broker: {ex}");
            }
        }
        
        private async Task ProcessToBrokerAsync()
        {
            var buffer = new byte[4096];
            
            try
            {
                while (!_disposed)
                {
                    var receivedBytes = await _upstreamSocket!.ReceiveAsync(new ArraySegment<byte>(buffer));
                    if (receivedBytes <= 0)
                        break;
                    
                    // Encrypt data and send to broker
                    await ProcessPlainDataAsync(buffer, receivedBytes);
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing to broker: {ex}");
            }
        }
        
        private async Task ProcessDecryptedDataAsync(MultiplexedMessage message)
        {
            try
            {
                Console.WriteLine($"Server received {message.Length} bytes from broker for channel {message.ChannelId}");
                
                // Decrypt the data before sending to upstream
                int start = 0;
                int decryptedLength = message.Length;
                var data = new byte[message.Length];
                Array.Copy(message.Data, 0, data, 0, message.Length);
                
                _decryptTransform!.transform(data, ref start, ref decryptedLength);
                
                Console.WriteLine($"Server decrypted {message.Length} bytes to {decryptedLength} bytes");
                
                // Send decrypted data to upstream
                await _upstreamSocket!.SendAsync(new ArraySegment<byte>(data, start, decryptedLength));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing decrypted data: {ex}");
            }
        }
        
        private async Task ProcessPlainDataAsync(byte[] buffer, int length)
        {
            try
            {
                // Encrypt the data - need space for length header and IV
                int start = 20; // Space for length header (4) + IV (16)
                int encryptedLength = length;
                var data = new byte[buffer.Length + 20]; // Extra space for header and IV
                Array.Copy(buffer, 0, data, start, length);
                
                _encryptTransform!.transform(data, ref start, ref encryptedLength);
                
                Console.WriteLine($"Server encrypted {length} bytes to {encryptedLength} bytes");
                
                // Send encrypted data to broker as MultiplexedMessage
                var message = new MultiplexedMessage(1, data, encryptedLength); // Channel 1 for simplicity
                var messageBytes = message.ToBytes();
                
                await _brokerConnection!.SendAsync(new ArraySegment<byte>(messageBytes));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing plain data: {ex}");
            }
        }
    }
}