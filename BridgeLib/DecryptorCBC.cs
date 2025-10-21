using System.Security.Cryptography;

namespace BridgeLib
{
    public class DecryptorCBC : MessageTransform
    {
        SymmetricAlgorithm _cipher;
        HashAlgorithm _hash;
        int _bsize;
        int _hashSize;
        byte[] _lastEncryptedBlock, _blockBuffer;
        object _lock = new object();

        public int blockSize { get { return _bsize; } }

        public DecryptorCBC(SymmetricAlgorithm cipher)
        {
            _cipher = cipher;
            _hash = SHA256.Create();
            _bsize = cipher.BlockSize / 8;
            _hashSize = _hash.HashSize / 8;
            _lastEncryptedBlock = new byte[_bsize];
            _blockBuffer = new byte[_bsize];
        }

        public bool transform(byte[] data, ref int start, ref int length)
        {
            lock (_lock)
            {
                if (length < 4 + _bsize + _hashSize)
                    throw new ArgumentException("Message is too short.");

                int originalLength = data[start + 0]
                    | (data[start + 1] << 8)
                    | (data[start + 2] << 16)
                    | (data[start + 3] << 24);

                start += 4;
                length -= 4;

                int digestOffset = start + length - _hashSize;
                length -= _hashSize;

                if (length < originalLength + _bsize)
                    throw new ArgumentException("Message length in header is larger than size of actual received data.");
                if (length % _bsize != 0)
                    throw new ArgumentException("Message is not padded properly.");

                // Decrypt blocks
                for (int blockStart = 0; blockStart < length; blockStart += _bsize)
                {
                    Array.Copy(data, start + blockStart, _blockBuffer, 0, _bsize);

                    _cipher.DecryptEcb(
                        new Span<byte>(data, start + blockStart, _bsize),
                        new Span<byte>(data, start + blockStart, _bsize),
                        PaddingMode.None);

                    for (int i = 0; i < _bsize; ++i)
                        data[start + blockStart + i] ^= _lastEncryptedBlock[i];

                    var temp = _lastEncryptedBlock;
                    _lastEncryptedBlock = _blockBuffer;
                    _blockBuffer = temp;
                }

                start += _bsize;
                length = originalLength;

                // Verify message digest
                var digest = _hash.ComputeHash(data, start, length);
                for (int i = 0; i < digest.Length; ++i)
                    if (digest[i] != data[digestOffset + i])
                        return false;
            }

            return true;
        }

        public void Dispose()
        {
            _hash.Dispose();
        }
    }
}
