using BridgeLib;
using System.Configuration;
using System.ServiceProcess;

namespace BridgeService
{
    internal class Program
    {
        static Config loadConfig()
        {
            var config = new Config();
            config.listeningPort = int.Parse(ConfigurationManager.AppSettings["localPort"]!);
            config.remotePort = int.Parse(ConfigurationManager.AppSettings["remotePort"]!);
            config.remoteHost = ConfigurationManager.AppSettings["remoteHost"]!;
            config.isEncryptor = int.Parse(ConfigurationManager.AppSettings["encryptor"]!) != 0;
            config.passphrase = ConfigurationManager.AppSettings["passphrase"]!;
            config.protocol = ConfigurationManager.AppSettings["protocol"] ?? "tcp";
            config.mode = ConfigurationManager.AppSettings["mode"] ?? "bridge";
            config.brokerHost = ConfigurationManager.AppSettings["brokerHost"];
            config.brokerPort = int.Parse(ConfigurationManager.AppSettings["brokerPort"] ?? "0");

            return config;
        }

        static void Main(string[] args)
        {
            if (args.Length == 1 && args[0] == "-t")
            {
                // Test mode - TCP
                var down = new Config();
                down.passphrase = "12345";
                down.listeningPort = 10000;
                down.remoteHost = "127.0.0.1";
                down.remotePort = 10002;
                down.isEncryptor = true;
                down.protocol = "tcp";

                var up = new Config();
                up.passphrase = "12345";
                up.listeningPort = 10002;
                up.remoteHost = "127.0.0.1";
                up.remotePort = 10001;
                up.isEncryptor = false;
                up.protocol = "tcp";

                Task.Factory.StartNew(new TcpServer(down).run);
                Task.Factory.StartNew(new TcpServer(up).run);

                while (Console.ReadLine() != "exit")
                    ;
            }
            else if (args.Length == 1 && args[0] == "-tu")
            {
                // Test mode - UDP
                var down = new Config();
                down.passphrase = "12345";
                down.listeningPort = 10000;
                down.remoteHost = "127.0.0.1";
                down.remotePort = 10002;
                down.isEncryptor = true;
                down.protocol = "udp";

                var up = new Config();
                up.passphrase = "12345";
                up.listeningPort = 10002;
                up.remoteHost = "127.0.0.1";
                up.remotePort = 10001;
                up.isEncryptor = false;
                up.protocol = "udp";

                Task.Factory.StartNew(new UdpServer(down).run);
                Task.Factory.StartNew(new UdpServer(up).run);

                while (Console.ReadLine() != "exit")
                    ;
            }
            else if (args.Length > 0 && args[0] == "-c")
            {
                // arguments: -c <key> <local port> <remote host> <remote port> <encryptor?> [protocol]
                if (args.Length < 6 || args.Length > 7)
                {
                    Console.WriteLine("Invalid program arguments.");
                    Console.WriteLine("Usage: -c <key> <local port> <remote host> <remote port> <encryptor?> [protocol]");
                    Console.WriteLine("Protocol: tcp (default) or udp");
                    return;
                }

                var config = new Config();
                config.passphrase = args[1];
                config.listeningPort = int.Parse(args[2]);
                config.remoteHost = args[3];
                config.remotePort = int.Parse(args[4]);
                config.isEncryptor = int.Parse(args[5]) != 0;
                config.protocol = args.Length == 7 ? args[6] : "tcp";

                IDisposable server;
                if (config.protocol.ToLower() == "udp")
                {
                    server = new UdpServer(config);
                    Task.Factory.StartNew(((UdpServer)server).run);
                }
                else
                {
                    server = new TcpServer(config);
                    Task.Factory.StartNew(((TcpServer)server).run);
                }

                while (Console.ReadLine() != "exit")
                    ;
                
                server.Dispose();
            }
            else if (args.Length == 1 && args[0] == "-i")
            {
                var config = loadConfig();
                IDisposable server;
                if (config.mode.ToLower() == "client")
                {
                    server = new Client(config);
                    Task.Factory.StartNew(async () => await ((Client)server).StartAsync());
                }
                else if (config.protocol.ToLower() == "udp")
                {
                    server = new UdpServer(config);
                    Task.Factory.StartNew(((UdpServer)server).run);
                }
                else
                {
                    server = new TcpServer(config);
                    Task.Factory.StartNew(((TcpServer)server).run);
                }

                Console.WriteLine($"Service started ({config.mode.ToUpper()}). Type \"exit\" to stop.");
                while (Console.ReadLine() != "exit")
                    ;
                
                server.Dispose();
            }
            else if (args.Length == 0)
            {
                // Run as service.
                var config = loadConfig();
                ServiceBase.Run(new NetworkBridgeService(config));
            }
            else
            {
                Console.WriteLine("Invalid program arguments.");
            }
        }
    }

    internal class NetworkBridgeService : ServiceBase
    {
        Config _config;
        IDisposable? _server = null;

        public NetworkBridgeService(Config config)
        {
            _config = config;
        }

        protected override void OnStart(string[] serviceArgs)
        {
            if (_config.mode.ToLower() == "client")
            {
                _server = new Client(_config);
                Task.Factory.StartNew(async () => await ((Client)_server).StartAsync());
            }
            else if (_config.protocol.ToLower() == "udp")
            {
                _server = new UdpServer(_config);
                Task.Factory.StartNew(((UdpServer)_server).run);
            }
            else
            {
                _server = new TcpServer(_config);
                Task.Factory.StartNew(((TcpServer)_server).run);
            }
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
}