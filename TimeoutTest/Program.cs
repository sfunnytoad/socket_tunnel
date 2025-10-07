using BridgeLib;
using System.Net;
using System.Net.Sockets;

namespace TimeoutTest
{
    class Program
    {
        static async Task Main(string[] args)
        {
            Console.WriteLine("=== Testing Channel Timeout Functionality ===");
            
            // Create broker with short timeout for testing
            var config = new Config
            {
                listeningPort = 13000,
                remotePort = 13001,
                channelExpiryTimeout = 5000 // 5 seconds timeout
            };
            
            var broker = new Broker(config);
            await broker.StartAsync();
            
            Console.WriteLine("Broker started with 5-second channel timeout");
            
            // Connect a client
            var clientSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await clientSocket.ConnectAsync(new IPEndPoint(IPAddress.Parse("127.0.0.1"), 13000));
            Console.WriteLine("Client connected - should create Channel 1");
            
            // Disconnect the client immediately to simulate idle channel
            clientSocket.Dispose();
            Console.WriteLine("Client disconnected - channel should become idle");
            
            // Wait for timeout
            Console.WriteLine("Waiting 7 seconds for channel timeout...");
            await Task.Delay(7000);
            
            // Try to send data from server side - should fail because channel was timed out
            try
            {
                var serverSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                await serverSocket.ConnectAsync(new IPEndPoint(IPAddress.Parse("127.0.0.1"), 13001));
                Console.WriteLine("Server connected to broker");
                
                // Create a multiplexed message for the timed-out channel
                var message = new MultiplexedMessage(1, new byte[] { 1, 2, 3, 4 }, 4);
                var messageBytes = message.ToBytes();
                await serverSocket.SendAsync(new ArraySegment<byte>(messageBytes));
                
                Console.WriteLine("❌ Data sent successfully - timeout not working!");
                serverSocket.Dispose();
            }
            catch (Exception ex)
            {
                Console.WriteLine($"✅ Data send failed as expected: {ex.Message}");
            }
            
            // Cleanup
            broker.Dispose();
            
            Console.WriteLine("Timeout test completed");
        }
    }
}