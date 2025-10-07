using BridgeLib;

namespace TestRunner
{
    class Program
    {
        static async Task Main(string[] args)
        {
            Console.WriteLine("=== Data Transport Test Runner ===");
            
            var test = new DataTransportTest();
            var result = await test.RunFullTransportTest();
            
            Console.WriteLine($"\n=== Test Result: {(result ? "PASS" : "FAIL")} ===");
            
            if (result)
            {
                Console.WriteLine("✅ All data transported correctly!");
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
