using BridgeLib;
using System.Configuration;
using System.ServiceProcess;

namespace BridgeService
{
    internal class NetworkBridgeService : ServiceBase
    {
        Config _config;
        TcpServer? _server = null;

        public NetworkBridgeService(Config config)
        {
            _config = config;
        }

        protected override void OnStart(string[] args)
        {
            _server = new TcpServer(_config);
            Task.Factory.StartNew(_server.run);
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
            config.listeningPort = int.Parse(ConfigurationManager.AppSettings["localPort"]!);
            config.remotePort = int.Parse(ConfigurationManager.AppSettings["remotePort"]!);
            config.remoteHost = ConfigurationManager.AppSettings["remoteHost"]!;
            config.isEncryptor = int.Parse(ConfigurationManager.AppSettings["encryptor"]!) != 0;
            config.passphrase = ConfigurationManager.AppSettings["passphrase"]!;

            return config;
        }

        static void Main(string[] args)
        {
            if (args.Length == 1 && args[0] == "-t")
            {
                // Test mode
                var down = new Config();
                down.passphrase = "12345";
                down.listeningPort = 10000;
                down.remoteHost = "127.0.0.1";
                down.remotePort = 10002;
                down.isEncryptor = true;

                var up = new Config();
                up.passphrase = "12345";
                up.listeningPort = 10002;
                up.remoteHost = "127.0.0.1";
                up.remotePort = 10001;
                up.isEncryptor = false;

                Task.Factory.StartNew(new TcpServer(down).run);
                Task.Factory.StartNew(new TcpServer(up).run);

                while (Console.ReadLine() != "exit")
                    ;
            }
            else if (args.Length > 0 && args[0] == "-c")
            {
                // arguments: -c <key> <local port> <remote host> <remote port> <encryptor?>
                if (args.Length != 6)
                {
                    Console.WriteLine("Invalid program arguments.");
                    return;
                }

                var config = new Config();
                config.passphrase = args[1];
                config.listeningPort = int.Parse(args[2]);
                config.remoteHost = args[3];
                config.remotePort = int.Parse(args[4]);
                config.isEncryptor = int.Parse(args[5]) != 0;

                var server = new TcpServer(config);
                Task.Factory.StartNew(server.run);

                while (Console.ReadLine() != "exit")
                    ;
            }
            else if (args.Length == 1 && args[0] == "-i")
            {
                var config = loadConfig();
                using (var server = new TcpServer(config))
                {
                    Task.Factory.StartNew(server.run);

                    Console.WriteLine("Service started. Type \"exit\" to stop.");
                    while (Console.ReadLine() != "exit")
                        ;
                }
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
}
