using BridgeLib;

namespace TestRunner
{
    class Program
    {
        static async Task Main(string[] args)
        {
            Console.WriteLine("=== Data Transport Test Runner ===");
            
            var test = new DataTransportTest();
            
            // Run TCP test
            Console.WriteLine("\n=== Running TCP Test ===");
            var tcpResult = await test.RunFullTransportTest();
            Console.WriteLine($"TCP Test Result: {(tcpResult ? "PASS" : "FAIL")}");
            
            // Run UDP test
            Console.WriteLine("\n=== Running UDP Test ===");
            var udpResult = await test.RunUdpTransportTest();
            Console.WriteLine($"UDP Test Result: {(udpResult ? "PASS" : "FAIL")}");
            
            var overallResult = tcpResult && udpResult;
            Console.WriteLine($"\n=== Overall Test Result: {(overallResult ? "PASS" : "FAIL")} ===");
            
            if (overallResult)
            {
                Console.WriteLine("✅ All TCP data transported correctly!");
                Console.WriteLine("✅ All UDP data transported correctly!");
                Console.WriteLine("✅ Encryption/decryption working properly!");
                Console.WriteLine("✅ Multiplexed channels functioning!");
                Console.WriteLine("✅ End-to-end data integrity verified!");
            }
            else
            {
                Console.WriteLine("❌ Test failed - data integrity compromised!");
                Environment.Exit(1);
            }
        }
    }
}
