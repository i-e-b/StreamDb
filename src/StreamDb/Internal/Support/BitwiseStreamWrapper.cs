using System;
using System.IO;

namespace StreamDb.Internal.Support
{
    /// <summary>
    /// A bitwise wrapper around a byte stream. Also provides run-out
    /// </summary>
    public class BitwiseStreamWrapper {
        private readonly Stream _original;
        private int _runoutBits;

        private bool _inRunOut;
        private byte _readMask, _writeMask;
        private int _nextOut, _currentIn;

        /// <summary>
        /// Create a bitwise reader over a stream
        /// </summary>
        public BitwiseStreamWrapper(Stream original, int runoutBits)
        {
            _original = original ?? throw new Exception("Must not wrap a null stream");
            _runoutBits = runoutBits;

            _inRunOut = false;
            _readMask = 1;
            _writeMask = 0x80;
            _nextOut = 0;
            _currentIn = 0;
        }

        /// <summary>
        /// Write the current pending output byte (if any)
        /// </summary>
        public void Flush() {
            if (_writeMask == 0x80) return; // no pending byte
            _original.WriteByte((byte)_nextOut);
            _writeMask = 0x80;
            _nextOut = 0;
        }
        
        /// <summary>
        /// Write a single bit value to the stream
        /// </summary>
        public void WriteBit(int value){
            if (value != 0) _nextOut |= _writeMask;
            _writeMask >>= 1;

            if (_writeMask == 0)
            {
                _original.WriteByte((byte)_nextOut);
                _writeMask = 0x80;
                _nextOut = 0;
            }
        }

        /// <summary>
        /// Read a single bit value from the stream.
        /// Returns 1 or 0. Will return all zeros during run-out.
        /// </summary>
        public int ReadBit()
        {
            if (_inRunOut)
            {
                if (_runoutBits-- > 0) return 0;
                throw new Exception("End of input stream");
            }

            if (_readMask == 1)
            {
                _currentIn = _original.ReadByte();
                if (_currentIn < 0)
                {
                    _inRunOut = true;
                    if (_runoutBits-- > 0) return 0;
                    throw new Exception("End of input stream");
                }
                _readMask = 0x80;
            }
            else
            {
                _readMask >>= 1;
            }
            return ((_currentIn & _readMask) != 0) ? 1 : 0;
        }
        
        /// <summary>
        /// Read a single bit value from the stream.
        /// Returns true if data can be read. Includes run-out bits
        /// </summary>
        public bool TryReadBit_RO(out int b)
        {
            b=0;
            if (_inRunOut)
            {
                return _runoutBits-- > 0;
            }
            if (_readMask == 1)
            {
                _currentIn = _original.ReadByte();
                _readMask = 0x80;
                if (_currentIn < 0) { _inRunOut = true; return _runoutBits > 0; }
            }
            else
            {
                _readMask >>= 1;
            }
            b=((_currentIn & _readMask) != 0) ? 1 : 0;
            return true;
        }

        /// <summary>
        /// Returns true when the source bits are exhausted (excludes run-out)
        /// </summary>
        public bool IsEmpty()
        {
            return _inRunOut;
        }
    }
}