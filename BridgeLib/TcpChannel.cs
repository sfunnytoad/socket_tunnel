using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace BridgeLib
{
    public class TcpChannel : IDisposable
    {
        public const int headerSize = 20;
        public const int footerSize = 32;

        TcpServer _server;
        Aes _cipher;
        HashAlgorithm _hasher;
        MessageTransform _encryptTransform, _decryptTransform;
        Socket? _downstreamSocket, _upstreamSocket;
        object _lock = new object();
        TaskCompletionSource? _cancelExpiryTimer;

        public TcpChannel(TcpServer server, Socket clientSocket)
        {
            _server = server;

            _hasher = SHA256.Create();
            {
                var hash = _hasher.ComputeHash(Encoding.UTF8.GetBytes(server.config.passphrase!));
                _cipher = Aes.Create();
                _cipher.KeySize = 256;
                _cipher.Key = hash;
                _cipher.IV = new byte[16];
                _cipher.Mode = CipherMode.ECB;
            }

            _encryptTransform = new EncryptorCBC(_cipher);
            _decryptTransform = new DecryptorCBC(_cipher);

            _downstreamSocket = clientSocket;
            _upstreamSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        }

        public void Dispose()
        {
            _downstreamSocket?.Dispose();
            _upstreamSocket?.Dispose();

            _encryptTransform.Dispose();
            _decryptTransform.Dispose();

            _hasher.Dispose();
        }

        public void start()
        {
            Console.WriteLine($"Starting channel {_downstreamSocket!.RemoteEndPoint}.");

            _ = startAsync();
        }

        private async Task startAsync()
        {
            try
            {
                await _upstreamSocket!.ConnectAsync(new IPEndPoint(IPAddress.Parse(_server.config.remoteHost!), _server.config.remotePort));

                _ = runEncryptor();
                _ = runDecryptor();
                resetExpiryTimer();
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
                Dispose();
            }
        }

        private async Task runEncryptor()
        {
            var source = _server.config.isEncryptor ? _downstreamSocket : _upstreamSocket;
            var dest = _server.config.isEncryptor ? _upstreamSocket : _downstreamSocket;

            byte[] buffer = new byte[headerSize + _server.config.mtu + footerSize];
            int receiveOffset = headerSize;
            int receiveEnd = buffer.Length - footerSize;

            try
            {
                for (; ; )
                {
                    var receivedBytes = await source!.ReceiveAsync(new ArraySegment<byte>(buffer, receiveOffset, receiveEnd - receiveOffset));
                    if (receivedBytes <= 0)
                        break;

                    resetExpiryTimer();

                    int start = receiveOffset;
                    int length = receivedBytes;

                    Console.WriteLine($"<< {length} bytes");
                    DebugUtil.dumpData(buffer, start, length);

                    _encryptTransform.transform(buffer, ref start, ref length);

                    await dest!.SendAsync(new ArraySegment<byte>(buffer, start, length));
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
            }
        }

        private async Task runDecryptor()
        {
            var source = _server.config.isEncryptor ? _upstreamSocket : _downstreamSocket;
            var dest = _server.config.isEncryptor ? _downstreamSocket : _upstreamSocket;

            var buffer = new byte[headerSize + _server.config.mtu + footerSize];

            try
            {
                for (; ; )
                {
                    int start = 0, length = 0;
                    while (length < 4)
                    {
                        var receivedBytes = await source!.ReceiveAsync(
                            new ArraySegment<byte>(buffer, start + length, 4 - length));
                        if (receivedBytes <= 0)
                            return;

                        length += receivedBytes;
                    }

                    int paddedLen = headerSize + ((
                        (buffer[start + 0] << 0) |
                        (buffer[start + 1] << 8) |
                        (buffer[start + 2] << 16) |
                        (buffer[start + 3] << 24)
                        ) + _decryptTransform.blockSize - 1)
                        / _decryptTransform.blockSize * _decryptTransform.blockSize
                        + footerSize;
                    while (length < paddedLen)
                    {
                        var receivedBytes = await source!.ReceiveAsync(
                            new ArraySegment<byte>(buffer, start + length, paddedLen - length));
                        if (receivedBytes <= 0)
                            return;

                        length += receivedBytes;
                    }

                    resetExpiryTimer();
                    _decryptTransform.transform(buffer, ref start, ref length);

                    Console.WriteLine($">> {length} bytes");
                    DebugUtil.dumpData(buffer, start, length);

                    await dest!.SendAsync(new ArraySegment<byte>(buffer, start, length));
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
            }
        }

        private void resetExpiryTimer()
        {
            TaskCompletionSource? originalExpiry;
            lock (_lock)
            {
                originalExpiry = _cancelExpiryTimer;
                _cancelExpiryTimer = new TaskCompletionSource();
            }

            originalExpiry?.SetResult();
            _ = monitorExpiry(_cancelExpiryTimer.Task);
        }

        private async Task monitorExpiry(Task cancel)
        {
            var delayTask = Task.Delay(_server.config.channelExpiryTimeout);
            if (await Task.WhenAny(delayTask, cancel) == delayTask)
            {
                _server.removeChannel(this);

                lock (_lock)
                {
                    // Just mark as expired, dispose outside lock
                }
                
                Dispose();
                Console.WriteLine($"Channel {_downstreamSocket!.RemoteEndPoint} expired.");
            }
        }
    }
}
