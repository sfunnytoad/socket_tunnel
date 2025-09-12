namespace BridgeLib
{
    public interface MessageTransform : IDisposable
    {
        void transform(byte[] data, ref int start, ref int length);
    }
}
