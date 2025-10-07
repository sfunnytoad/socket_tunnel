using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace BridgeLib
{
    public class DataTransportTest
    {
        private const string TEST_PASSPHRASE = "test12345";
        private const int BROKER_CLIENT_PORT = 12000;
        private const int BROKER_SERVER_PORT = 12001;
        private const int SERVER_UPSTREAM_PORT = 12005;
        private const int CLIENT_DOWNSTREAM_PORT = 12006;
        private const int TEST_DATA_SIZE = 1024;

        public async Task<bool> RunFullTransportTest()
        {
            Console.WriteLine("=== Starting Full Data Transport Test ===");
            
            try
            {
                // Generate test data
                var originalData = GenerateTestData(TEST_DATA_SIZE);
                Console.WriteLine($"Generated test data: {originalData.Length} bytes");
                Console.WriteLine($"Data hash: {ComputeHash(originalData)}");

                // Start all components in proper sequence
                var broker = await StartBroker();
                await Task.Delay(500); // Give broker time to start listening
                
                var server = await StartServer();
                await Task.Delay(500); // Give server time to start listening
                
                var upstream = await StartUpstream();
                await Task.Delay(500); // Give upstream time to connect
                
                var client = await StartClient();
                await Task.Delay(500); // Give client time to start listening
                
                var downstream = await StartDownstream();
                await Task.Delay(1000); // Give downstream time to connect

                // Test upstream -> downstream direction
                Console.WriteLine("\n=== Testing Upstream -> Downstream ===");
                await upstream.SendAsync(originalData, 0, originalData.Length);
                await Task.Delay(2000); // Wait for data to propagate
                var receivedData1 = await downstream.ReceiveAsync();
                var isDataIntact1 = VerifyDataIntegrity(originalData, receivedData1);
                Console.WriteLine($"Upstream->Downstream: {(isDataIntact1 ? "PASS" : "FAIL")}");

                // Test downstream -> upstream direction
                Console.WriteLine("\n=== Testing Downstream -> Upstream ===");
                var reverseData = GenerateTestData(TEST_DATA_SIZE);
                Console.WriteLine($"Generated reverse test data: {reverseData.Length} bytes");
                Console.WriteLine($"Reverse data hash: {ComputeHash(reverseData)}");
                
                await downstream.SendAsync(reverseData, 0, reverseData.Length);
                await Task.Delay(2000); // Wait for data to propagate
                var receivedData2 = await upstream.ReceiveAsync();
                var isDataIntact2 = VerifyDataIntegrity(reverseData, receivedData2);
                Console.WriteLine($"Downstream->Upstream: {(isDataIntact2 ? "PASS" : "FAIL")}");

                // Verify both directions
                var isBidirectionalIntact = isDataIntact1 && isDataIntact2;
                
                Console.WriteLine($"\n=== Final Results ===");
                Console.WriteLine($"Original data hash: {ComputeHash(originalData)}");
                Console.WriteLine($"Received data hash (U->D): {ComputeHash(receivedData1)}");
                Console.WriteLine($"Reverse data hash: {ComputeHash(reverseData)}");
                Console.WriteLine($"Received data hash (D->U): {ComputeHash(receivedData2)}");
                Console.WriteLine($"Bidirectional data integrity: {(isBidirectionalIntact ? "PASS" : "FAIL")}");

                // Cleanup
                await Cleanup(broker, server, client, upstream, downstream);

                return isBidirectionalIntact;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Test failed with exception: {ex}");
                return false;
            }
        }

        private byte[] GenerateTestData(int size)
        {
            var data = new byte[size];
            var random = new Random(42); // Fixed seed for reproducible tests
            random.NextBytes(data);
            return data;
        }

        private string ComputeHash(byte[] data)
        {
            using var sha256 = SHA256.Create();
            var hash = sha256.ComputeHash(data);
            return Convert.ToHexString(hash)[..16]; // First 16 chars for readability
        }

        private bool VerifyDataIntegrity(byte[] original, byte[] received)
        {
            if (original.Length != received.Length)
            {
                Console.WriteLine($"Length mismatch: original={original.Length}, received={received.Length}");
                return false;
            }

            for (int i = 0; i < original.Length; i++)
            {
                if (original[i] != received[i])
                {
                    Console.WriteLine($"Data mismatch at position {i}: original={original[i]}, received={received[i]}");
                    return false;
                }
            }

            return true;
        }

        private async Task<TestBroker> StartBroker()
        {
            var config = new Config
            {
                listeningPort = BROKER_CLIENT_PORT,
                remotePort = BROKER_SERVER_PORT,
                passphrase = TEST_PASSPHRASE
            };

            var broker = new TestBroker(config);
            await broker.StartAsync();
            Console.WriteLine($"Broker started - Client port: {BROKER_CLIENT_PORT}, Server port: {BROKER_SERVER_PORT}");
            return broker;
        }

        private async Task<TestServer> StartServer()
        {
            var config = new Config
            {
                listeningPort = SERVER_UPSTREAM_PORT, // Server listens on upstream port
                remoteHost = "127.0.0.1",
                remotePort = BROKER_SERVER_PORT, // Server connects to broker's server port
                isEncryptor = false,
                passphrase = TEST_PASSPHRASE
            };

            var server = new TestServer(config);
            await server.StartAsync();
            Console.WriteLine($"Server started - Broker: 127.0.0.1:{BROKER_SERVER_PORT}, Upstream: 127.0.0.1:{SERVER_UPSTREAM_PORT}");
            return server;
        }

        private async Task<TestClient> StartClient()
        {
            var config = new Config
            {
                listeningPort = CLIENT_DOWNSTREAM_PORT,
                remoteHost = "127.0.0.1",
                remotePort = CLIENT_DOWNSTREAM_PORT, // Client connects to downstream on this port
                brokerHost = "127.0.0.1",
                brokerPort = BROKER_CLIENT_PORT,
                isEncryptor = true,
                passphrase = TEST_PASSPHRASE
            };

            var client = new TestClient(config);
            await client.StartAsync();
            Console.WriteLine($"Client started - Downstream: 127.0.0.1:{CLIENT_DOWNSTREAM_PORT}, Broker: 127.0.0.1:{BROKER_CLIENT_PORT}");
            return client;
        }

        private async Task<TestUpstream> StartUpstream()
        {
            var upstream = new TestUpstream(SERVER_UPSTREAM_PORT);
            await upstream.StartAsync();
            Console.WriteLine($"Upstream will connect to server on port {SERVER_UPSTREAM_PORT}");
            return upstream;
        }

        private async Task<TestDownstream> StartDownstream()
        {
            var downstream = new TestDownstream(CLIENT_DOWNSTREAM_PORT);
            await downstream.StartAsync();
            Console.WriteLine($"Downstream will connect to client on port {CLIENT_DOWNSTREAM_PORT}");
            return downstream;
        }

        private async Task Cleanup(params IDisposable[] components)
        {
            foreach (var component in components)
            {
                component?.Dispose();
            }
            await Task.Delay(500); // Give time for cleanup
        }
    }

    // Test wrapper classes that expose necessary methods
    public class TestBroker : Broker
    {
        public TestBroker(Config config) : base(config) { }
    }

    public class TestServer : Server
    {
        public TestServer(Config config) : base(config) { }
    }

    public class TestClient : Client
    {
        public TestClient(Config config) : base(config) { }
    }

    public class TestUpstream : IDisposable
    {
        private Socket? _connection;
        private readonly int _port;

        public TestUpstream(int port)
        {
            _port = port;
        }

        public async Task StartAsync()
        {
            // Connect to server
            _connection = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await _connection.ConnectAsync(new IPEndPoint(IPAddress.Parse("127.0.0.1"), _port));
            Console.WriteLine($"Upstream connected to server on port {_port}");
        }

        public async Task SendAsync(byte[] data, int offset, int count)
        {
            if (_connection == null)
            {
                throw new InvalidOperationException("Upstream not connected");
            }
            
            await _connection.SendAsync(new ArraySegment<byte>(data, offset, count));
            Console.WriteLine($"Upstream sent {count} bytes");
        }

        public async Task<byte[]> ReceiveAsync()
        {
            if (_connection == null)
            {
                throw new InvalidOperationException("Upstream not connected");
            }

            var buffer = new byte[4096];
            var receivedBytes = await _connection.ReceiveAsync(new ArraySegment<byte>(buffer));
            
            var receivedData = new byte[receivedBytes];
            Array.Copy(buffer, receivedData, receivedBytes);
            
            Console.WriteLine($"Upstream received {receivedBytes} bytes");
            return receivedData;
        }

        public void Dispose()
        {
            _connection?.Dispose();
        }
    }

    public class TestDownstream : IDisposable
    {
        private Socket? _connection;
        private readonly int _port;
        private byte[]? _receivedData;

        public TestDownstream(int port)
        {
            _port = port;
        }

        public async Task StartAsync()
        {
            // Connect to client
            _connection = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await _connection.ConnectAsync(new IPEndPoint(IPAddress.Parse("127.0.0.1"), _port));
            Console.WriteLine($"Downstream connected to client on port {_port}");
        }

        public async Task<byte[]> ReceiveAsync()
        {
            if (_connection == null)
            {
                throw new InvalidOperationException("Downstream not connected");
            }

            var buffer = new byte[4096];
            var receivedBytes = await _connection.ReceiveAsync(new ArraySegment<byte>(buffer));
            
            _receivedData = new byte[receivedBytes];
            Array.Copy(buffer, _receivedData, receivedBytes);
            
            Console.WriteLine($"Downstream received {receivedBytes} bytes");
            return _receivedData;
        }

        public async Task SendAsync(byte[] data, int offset, int count)
        {
            if (_connection == null)
            {
                throw new InvalidOperationException("Downstream not connected");
            }
            
            await _connection.SendAsync(new ArraySegment<byte>(data, offset, count));
            Console.WriteLine($"Downstream sent {count} bytes");
        }

        public void Dispose()
        {
            _connection?.Dispose();
        }
    }
}
