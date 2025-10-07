using System.Net;
using System.Net.Sockets;

namespace BridgeLib
{
    public class MultiplexedChannel
    {
        public const int ChannelHeaderSize = 8; // 4 bytes for channel ID + 4 bytes for data length
        
        public uint ChannelId { get; set; }
        public Socket? Socket { get; set; }
        public EndPoint? RemoteEndPoint { get; set; }
        public DateTime LastActivity { get; set; }
        public bool IsActive { get; set; } = true;
        public CancellationTokenSource? TimeoutCts { get; set; }
        
        public MultiplexedChannel(uint channelId, Socket socket, EndPoint remoteEndPoint)
        {
            ChannelId = channelId;
            Socket = socket;
            RemoteEndPoint = remoteEndPoint;
            LastActivity = DateTime.UtcNow;
        }
        
        public void UpdateActivity()
        {
            LastActivity = DateTime.UtcNow;
        }
        
        public void StartTimeout(int timeoutMs, Func<uint, Task> timeoutCallback)
        {
            // Cancel existing timeout if any
            TimeoutCts?.Cancel();
            TimeoutCts?.Dispose();
            
            // Update activity timestamp
            LastActivity = DateTime.UtcNow;
            
            // Start new timeout
            TimeoutCts = new CancellationTokenSource();
            _ = TimeoutTask(timeoutMs, timeoutCallback);
        }
        
        private async Task TimeoutTask(int timeoutMs, Func<uint, Task> timeoutCallback)
        {
            try
            {
                await Task.Delay(timeoutMs, TimeoutCts!.Token);
                await timeoutCallback(ChannelId);
            }
            catch (OperationCanceledException)
            {
                // Timeout was cancelled (activity occurred) - this is normal
            }
        }
        
        public void Dispose()
        {
            IsActive = false;
            TimeoutCts?.Cancel();
            TimeoutCts?.Dispose();
            Socket?.Dispose();
            Socket = null;
        }
    }
    
    public class MultiplexedMessage
    {
        public uint ChannelId { get; set; }
        public byte[] Data { get; set; }
        public int Length { get; set; }
        
        public MultiplexedMessage(uint channelId, byte[] data, int length)
        {
            ChannelId = channelId;
            Data = data;
            Length = length;
        }
        
        public byte[] ToBytes()
        {
            var result = new byte[MultiplexedChannel.ChannelHeaderSize + Length];
            
            // Channel ID (4 bytes, little-endian)
            result[0] = (byte)(ChannelId & 0xFF);
            result[1] = (byte)((ChannelId >> 8) & 0xFF);
            result[2] = (byte)((ChannelId >> 16) & 0xFF);
            result[3] = (byte)((ChannelId >> 24) & 0xFF);
            
            // Data length (4 bytes, little-endian)
            result[4] = (byte)(Length & 0xFF);
            result[5] = (byte)((Length >> 8) & 0xFF);
            result[6] = (byte)((Length >> 16) & 0xFF);
            result[7] = (byte)((Length >> 24) & 0xFF);
            
            // Data
            Array.Copy(Data, 0, result, MultiplexedChannel.ChannelHeaderSize, Length);
            
            return result;
        }
        
        public static MultiplexedMessage? FromBytes(byte[] buffer, int offset, int length)
        {
            if (length < MultiplexedChannel.ChannelHeaderSize)
                return null;
                
            var channelId = (uint)(
                buffer[offset + 0] |
                (buffer[offset + 1] << 8) |
                (buffer[offset + 2] << 16) |
                (buffer[offset + 3] << 24)
            );
            
            var dataLength = (int)(
                buffer[offset + 4] |
                (buffer[offset + 5] << 8) |
                (buffer[offset + 6] << 16) |
                (buffer[offset + 7] << 24)
            );
            
            if (length < MultiplexedChannel.ChannelHeaderSize + dataLength)
                return null;
                
            var data = new byte[dataLength];
            Array.Copy(buffer, offset + MultiplexedChannel.ChannelHeaderSize, data, 0, dataLength);
            
            return new MultiplexedMessage(channelId, data, dataLength);
        }
    }
}
