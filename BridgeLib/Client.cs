using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace BridgeLib
{
    public class Client : IDisposable
    {
        private readonly Config _config;
        private Socket? _brokerConnection;
        private Socket? _downstreamSocket;
        private Aes? _cipher;
        private HashAlgorithm _hasher;
        private MessageTransform? _encryptTransform;
        private MessageTransform? _decryptTransform;
        private readonly object _lock = new object();
        private bool _disposed = false;
        
        public Client(Config config)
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
            _downstreamSocket?.Dispose();
            _encryptTransform?.Dispose();
            _decryptTransform?.Dispose();
            _cipher?.Dispose();
            _hasher.Dispose();
        }
        
        public async Task StartAsync()
        {
            // Connect to broker
            _brokerConnection = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await _brokerConnection.ConnectAsync(new IPEndPoint(IPAddress.Parse(_config.brokerHost!), _config.brokerPort));
            Console.WriteLine($"Client connected to broker at {_config.brokerHost}:{_config.brokerPort}");
            
            // Listen for downstream connections
            var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            listener.Bind(new IPEndPoint(IPAddress.Any, _config.listeningPort));
            listener.Listen();
            Console.WriteLine($"Client listening for downstream connections on port {_config.listeningPort}");
            
            // Accept downstream connection in background
            _ = Task.Run(async () =>
            {
                _downstreamSocket = await listener.AcceptAsync();
                Console.WriteLine($"Client accepted downstream connection");
                listener.Dispose();
                
                // Start processing after downstream connects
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
                    
                    // Decrypt the data and send to downstream
                    await ProcessEncryptedDataAsync(buffer, receivedBytes);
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
                    var receivedBytes = await _downstreamSocket!.ReceiveAsync(new ArraySegment<byte>(buffer));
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
        
        private async Task ProcessEncryptedDataAsync(byte[] buffer, int length)
        {
            try
            {
                // Decrypt the data received from broker
                int start = 0;
                int decryptedLength = length;
                var data = new byte[buffer.Length];
                Array.Copy(buffer, data, length);
                
                _decryptTransform!.transform(data, ref start, ref decryptedLength);
                
                Console.WriteLine($"Decrypted {length} bytes to {decryptedLength} bytes");
                
                // Send decrypted data to downstream
                await _downstreamSocket!.SendAsync(new ArraySegment<byte>(data, start, decryptedLength));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing encrypted data: {ex}");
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
                
                Console.WriteLine($"Client encrypted {length} bytes to {encryptedLength} bytes");
                
                // Send encrypted data directly to broker (not as MultiplexedMessage)
                await _brokerConnection!.SendAsync(new ArraySegment<byte>(data, start, encryptedLength));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing plain data: {ex}");
            }
        }
    }
}
