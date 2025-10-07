using BridgeLib;
using System.Configuration;
using System.ServiceProcess;

namespace BrokerService
{
    internal class BrokerNetworkService : IDisposable
    {
        Config _config;
        IDisposable? _broker = null;

        public BrokerNetworkService(Config config)
        {
            _config = config;
        }

        public void Dispose()
        {
            stop();
        }

        public void start()
        {
            if (_config.protocol == "tcp")
            {
                var broker = new TcpBroker(_config);
                Task.Factory.StartNew(broker.StartAsync);
                _broker = broker;
            }
            else if (_config.protocol == "udp")
            {
                var broker = new UdpBroker(_config);
                Task.Factory.StartNew(broker.StartAsync);
                _broker = broker;
            }
            else
                throw new ArgumentException($"Unsupported protocol: {_config.protocol}");
        }

        public void stop()
        {
            _broker?.Dispose();
            _broker = null;
        }
    }

    internal class BrokerNetworkWindowsService : ServiceBase
    {
        BrokerNetworkService _service;

        public BrokerNetworkWindowsService(Config config)
        {
            _service = new BrokerNetworkService(config);
        }

        protected override void OnStart(string[] serviceArgs)
        {
            _service.start();
        }

        protected override void OnStop()
        {
            _service.stop();
        }
    }

    internal class Program
    {
        static Config loadConfig()
        {
            var config = new Config();
            config.listeningPort = int.Parse(ConfigurationManager.AppSettings["clientPort"]!);
            config.remotePort = int.Parse(ConfigurationManager.AppSettings["serverPort"]!);
            config.passphrase = ConfigurationManager.AppSettings["passphrase"]!;
            config.protocol = ConfigurationManager.AppSettings["protocol"] ?? "tcp";

            return config;
        }

        static void Main(string[] args)
        {
            if (args.Length == 1 && args[0] == "-i")
            {
                var config = loadConfig();
                using (var service = new BrokerNetworkService(config))
                {
                    service.start();

                    Console.WriteLine("Type \"exit\" to stop.");
                    while (Console.ReadLine() != "exit")
                        ;

                    service.stop();
                }
            }
            else if (args.Length == 0)
            {
                // Run as service.
                var config = loadConfig();
                ServiceBase.Run(new BrokerNetworkWindowsService(config));
            }
            else if (args.Length >= 1 && args[0] == "-c")
            {
                if (args.Length < 4)
                {
                    Console.WriteLine("Invalid arguments. Expected: client-port server-port passphrase [protocol]");
                    return;
                }

                var config = new Config();
                config.listeningPort = int.Parse(args[1]); // client port
                config.remotePort = int.Parse(args[2]); // server port
                config.passphrase = args[3];
                config.protocol = args.Length >= 5 ? args[4] : "tcp";

                var service = new BrokerNetworkService(config);
                service.start();

                Thread.Sleep(Timeout.Infinite);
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