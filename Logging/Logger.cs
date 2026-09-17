using System;
using System.Threading;

namespace ArtworkSearchServerAsync.Logging
{
    // Thread-safe logger: svi taskovi i niti pisu u konzolu preko istog lock-a,
    // pa se poruke ne mesaju unutar jedne linije.
    public class Logger
    {
        private readonly object locker = new object();

        public void Log(string message)
        {
            lock (locker)
            {
                int threadId = Thread.CurrentThread.ManagedThreadId;
                string time = DateTime.Now.ToString("HH:mm:ss.fff");
                Console.WriteLine($"[{time}] [Nit {threadId}] {message}");
            }
        }
    }
}