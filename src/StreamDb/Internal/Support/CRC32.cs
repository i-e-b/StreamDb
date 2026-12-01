namespace StreamDb.Internal.Support
{
    /// <summary>
    /// CRC32 checksum
    /// </summary>
    public static class Crc32
    {
        private const uint DefaultPolynomial = 0xedb88320;
        private const uint DefaultSeed = 0xffffffff;

        private static readonly uint[] DefaultTable;

        static Crc32()
        {
            var createTable = new uint[256];
            for (int i = 0; i < 256; i++)
            {
                var entry = (uint)i;
                for (int j = 0; j < 8; j++) entry = (entry & 1) == 1 ? (entry >> 1) ^ DefaultPolynomial : entry >> 1;
                createTable[i] = entry;
            }

            DefaultTable = createTable;
        }

        /// <summary>
        /// Compute the CRC for 
        /// </summary>
        /// <param name="buffer"></param>
        /// <returns></returns>
        public static uint Compute(byte[] buffer)
        {
            var crc = DefaultSeed;
            foreach (var b in buffer)
            {
                crc = (crc >> 8) ^ DefaultTable[b ^ (crc & 0xff)];
            }
            return ~crc;
        }
    }
}
