using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace BridgeLib
{
    internal class DebugUtil
    {
        public static void dumpData(byte[] data, int start, int length)
        {
            for (int i = 0; i < length; i++)
            {
                Console.Write($"{data[start + i]:X2} ");
                if (i % 16 == 15)
                    Console.WriteLine();
            }

            if (length % 16 != 0)
                Console.WriteLine();
        }
    }
}
