namespace BridgeLib
{
    public interface MessageTransform : IDisposable
    {
        int blockSize { get; }
        void transform(byte[] data, ref int start, ref int length);
    }
}
