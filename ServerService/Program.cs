using BridgeLib;
using System.Configuration;
using System.ServiceProcess;

namespace ServerService
{
    internal class ServerNetworkService : IDisposable
    {
        Config _config;
        IDisposable? _server = null;

        public ServerNetworkService(Config config)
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
                var server = new TcpProxiedServer(_config);
                _server = server;
                Task.Factory.StartNew(server.StartAsync);
            }
            else if (_config.protocol == "udp")
            {
                var server = new UdpProxiedServer(_config);
                _server = server;
                Task.Factory.StartNew(server.StartAsync);
            }
            else
                throw new ArgumentException($"Unsupported protocol: {_config.protocol}");
        }

        public void stop()
        {
            _server?.Dispose();
            _server = null;
        }
    }

    internal class ServerNetworkWindowsService : ServiceBase
    {
        ServerNetworkService _service;

        public ServerNetworkWindowsService(Config config)
        {
            _service = new ServerNetworkService(config);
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
            config.remoteHost = ConfigurationManager.AppSettings["upstreamHost"]!;
            config.remotePort = int.Parse(ConfigurationManager.AppSettings["upstreamPort"]!);
            config.brokerHost = ConfigurationManager.AppSettings["brokerHost"]!;
            config.brokerPort = int.Parse(ConfigurationManager.AppSettings["brokerPort"]!);
            config.passphrase = ConfigurationManager.AppSettings["passphrase"]!;
            config.protocol = ConfigurationManager.AppSettings["protocol"] ?? "tcp";

            return config;
        }

        static void Main(string[] args)
        {
            if (args.Length == 1 && args[0] == "-i")
            {
                var config = loadConfig();
                using (var service = new ServerNetworkService(config))
                {
                    service.start();

                    Console.WriteLine($"Server started - Broker: {config.brokerHost}:{config.brokerPort}, Upstream: {config.remoteHost}:{config.remotePort}");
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
                ServiceBase.Run(new ServerNetworkWindowsService(config));
            }
            else if (args.Length >= 1 && args[0] == "-c")
            {
                if (args.Length < 6)
                {
                    Console.WriteLine("Invalid arguments. Expected: remote-host remote-port broker-host broker-port passphrase [protocol]");
                    return;
                }

                var config = new Config();
                config.remoteHost = args[1];
                config.remotePort = int.Parse(args[2]);
                config.brokerHost = args[3];
                config.brokerPort = int.Parse(args[4]);
                config.passphrase = args[5];
                config.protocol = args.Length >= 7 ? args[6] : "tcp";

                var service = new ServerNetworkService(config);
                service.start();
                Thread.Sleep(Timeout.Infinite);
            }
            else
            {
                Console.WriteLine("Invalid program arguments.");
                Console.WriteLine("Usage: ServerService.exe [-i]");
                Console.WriteLine("  -i: Interactive mode");
                Console.WriteLine("  No args: Run as Windows service");
            }
        }
    }
}