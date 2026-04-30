using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace codecrafters_redis.src.Resp
{
    public class RespParser
    {
        /// <summary>
        /// Parses one or more RESP arrays from a raw input string.
        /// args[2] -> COMMAND
        /// args[4] -> first parameter of the command
        /// </summary>
        /// <param name="input">Raw input string which contains RESP arrays.</param>
        /// <returns>Returns a list of token arrays, one per command found in the input.</returns>
        /// <exception cref="Exception"></exception>
        public static List<List<string>> ParseResp(string input)
        {
            var result = new List<List<string>>();
            int i = 0;

            while (i < input.Length)
            {
                var list = new List<string>();

                // Read array header: *N -> number of elements in the array
                if (input[i] != '*')
                    throw new Exception("Not valid format");

                i++;
                int count = ReadNumber(input, ref i);
                list.Add("*" + count);

                ExpectCRLF(input, ref i);

                // Read each bulk string element: $L\r\nvalue\r\n
                for (int j = 0; j < count; j++)
                {
                    // $L
                    if (input[i] != '$')
                        throw new Exception("Not valid format");

                    i++;
                    int len = ReadNumber(input, ref i);
                    list.Add("$" + len);

                    ExpectCRLF(input, ref i);

                    // valore
                    string value = input.Substring(i, len);
                    list.Add(value);

                    i += len;
                    ExpectCRLF(input, ref i);
                }

                result.Add(list);
            }

            return result;
        }

        /// <summary>
        /// Reads a decimal integer from s starting at i, advancing i past the digits.
        /// Stops at the first non-digit character (expected to be '\r').
        /// </summary>
        /// <param name="s">The input string containing the number.</param>
        /// <param name="i">The current index in the string, which will be advanced past the digits.</param>
        /// <returns>The parsed integer.</returns>
        static int ReadNumber(string s, ref int i)
        {
            int start = i;
            while (s[i] != '\r') i++;
            return int.Parse(s.Substring(start, i - start));
        }

        /// <summary>
        /// Asserts that s[i..i+1] == "\r\n" and advances i by 2.
        /// </summary>
        /// <param name="s">The input string containing the CRLF sequence.</param>
        /// <param name="i">The current index in the string, which will be advanced past the CRLF sequence.</param>
        /// <exception cref="Exception"></exception>
        static void ExpectCRLF(string s, ref int i)
        {
            if (s[i] != '\r' || s[i + 1] != '\n')
                throw new Exception("Expected CRLF");

            i += 2;
        }
    }
}
