using BridgeLib;
using System.Configuration;
using System.ServiceProcess;

namespace ServerService
{
    internal class ServerNetworkService : ServiceBase
    {
        Config _config;
        TcpProxiedServer? _server = null;

        public ServerNetworkService(Config config)
        {
            _config = config;
        }

        protected override void OnStart(string[] serviceArgs)
        {
            _server = new TcpProxiedServer(_config);
            Task.Factory.StartNew(async () => await _server.StartAsync());
        }

        protected override void OnStop()
        {
            _server?.Dispose();
            _server = null;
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
            config.listeningPort = int.Parse(ConfigurationManager.AppSettings["upstreamPort"]!);
            config.remotePort = int.Parse(ConfigurationManager.AppSettings["brokerPort"]!);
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
                using (var server = new TcpProxiedServer(config))
                {
                    Task.Factory.StartNew(async () => await server.StartAsync());

                    Console.WriteLine($"Server started - Broker: {config.remoteHost}:{config.remotePort}, Upstream: {config.remoteHost}:{config.listeningPort}");
                    Console.WriteLine("Type \"exit\" to stop.");
                    while (Console.ReadLine() != "exit")
                        ;
                }
            }
            else if (args.Length == 0)
            {
                // Run as service.
                var config = loadConfig();
                ServiceBase.Run(new ServerNetworkService(config));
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