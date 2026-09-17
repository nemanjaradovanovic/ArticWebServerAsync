using System.Collections.Generic;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

namespace ArtworkSearchServerAsync.Server
{
    
    public class RequestQueue
    {
        private readonly Queue<HttpListenerContext> queue = new Queue<HttpListenerContext>();
        private readonly object locker = new object();

        
        private readonly SemaphoreSlim available = new SemaphoreSlim(0);

        
        public int Enqueue(HttpListenerContext context)
        {
            int count;
            lock (locker)
            {
                queue.Enqueue(context);
                count = queue.Count;
            }

            available.Release();
            return count;
        }

        
        public async Task<HttpListenerContext> DequeueAsync()
        {
            await available.WaitAsync();

            lock (locker)
            {
                if (queue.Count == 0)
                {
                    return null;
                }

                return queue.Dequeue();
            }
        }

        
        public void Close(int workerCount)
        {
            available.Release(workerCount);
        }
    }
}