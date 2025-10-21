namespace BridgeLib
{
    public interface MessageTransform : IDisposable
    {
        int blockSize { get; }
        bool transform(byte[] data, ref int start, ref int length);
    }
}
