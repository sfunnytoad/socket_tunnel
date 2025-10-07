using BridgeLib;
using System.Configuration;
using System.ServiceProcess;

namespace BrokerService
{
    internal class BrokerNetworkService : ServiceBase
    {
        Config _config;
        TcpBroker? _broker = null;

        public BrokerNetworkService(Config config)
        {
            _config = config;
        }

        protected override void OnStart(string[] serviceArgs)
        {
            _broker = new TcpBroker(_config);
            Task.Factory.StartNew(async () => await _broker.StartAsync());
        }

        protected override void OnStop()
        {
            _broker?.Dispose();
            _broker = null;
        }

        public void start()
        {
            OnStart([]);
        }

        public void stop()
        {
            OnStop();
        }
    }

    internal class Program
    {
        static Config loadConfig()
        {
            var config = new Config();
            config.listeningPort = int.Parse(ConfigurationManager.AppSettings["clientPort"]!);
            config.remotePort = int.Parse(ConfigurationManager.AppSettings["serverPort"]!);
            config.remoteHost = ConfigurationManager.AppSettings["brokerHost"]!;
            config.passphrase = ConfigurationManager.AppSettings["passphrase"]!;
            config.protocol = ConfigurationManager.AppSettings["protocol"] ?? "tcp";

            return config;
        }

        static void Main(string[] args)
        {
            if (args.Length == 1 && args[0] == "-i")
            {
                var config = loadConfig();
                using (var broker = new TcpBroker(config))
                {
                    Task.Factory.StartNew(async () => await broker.StartAsync());

                    Console.WriteLine($"Broker started - Client port: {config.listeningPort}, Server port: {config.remotePort}");
                    Console.WriteLine("Type \"exit\" to stop.");
                    while (Console.ReadLine() != "exit")
                        ;
                }
            }
            else if (args.Length == 0)
            {
                // Run as service.
                var config = loadConfig();
                ServiceBase.Run(new BrokerNetworkService(config));
            }
            else
            {
                Console.WriteLine("Invalid program arguments.");
                Console.WriteLine("Usage: BrokerService.exe [-i]");
                Console.WriteLine("  -i: Interactive mode");
                Console.WriteLine("  No args: Run as Windows service");
            }
        }
    }
}