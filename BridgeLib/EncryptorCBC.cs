using System.Security.Cryptography;

namespace BridgeLib
{
    public class EncryptorCBC : MessageTransform
    {
        SymmetricAlgorithm _cipher;
        int _bsize;
        byte[] _lastEncryptedBlock;
        object _lock = new object();

        public int blockSize { get { return _bsize; } }

        public EncryptorCBC(SymmetricAlgorithm cipher)
        {
            _cipher = cipher;
            _bsize = cipher.BlockSize / 8;
            _lastEncryptedBlock = new byte[_bsize];
        }

        public void transform(byte[] data, ref int start, ref int length)
        {
            lock (_lock)
            {
                if (start < 4 + _bsize)
                    throw new ArgumentOutOfRangeException(nameof(start));

                int originalLength = length;

                // Pad input data
                length = (length + _bsize - 1) / _bsize * _bsize;
                if (start + length > data.Length)
                    throw new ArgumentException("Padded message would overflow provided buffer.");

                start -= _bsize;
                length += _bsize;
                Array.Fill(data, (byte)0, start, _bsize);

                // Encrypt blocks
                for (int blockStart = 0; blockStart < length; blockStart += _bsize)
                {
                    for (int i = 0; i < _bsize; ++i)
                        data[start + blockStart + i] ^= _lastEncryptedBlock[i];

                    _cipher.EncryptEcb(
                        new Span<byte>(data, start + blockStart, _bsize),
                        new Span<byte>(data, start + blockStart, _bsize),
                        PaddingMode.None);

                    Array.Copy(data, start + blockStart, _lastEncryptedBlock, 0, _bsize);
                }

                // Prepend original length
                start -= 4;
                data[start + 0] = (byte)((uint)originalLength >> 0);
                data[start + 1] = (byte)((uint)originalLength >> 8);
                data[start + 2] = (byte)((uint)originalLength >> 16);
                data[start + 3] = (byte)((uint)originalLength >> 24);
                length += 4;
            }
        }

        public void Dispose()
        {
        }
    }
}
