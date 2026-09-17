using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using ArtworkSearchServerAsync.Logging;

namespace ArtworkSearchServerAsync.Services
{
    public class TtlCache
    {
        private class CacheEntry
        {
            public Task<string> FetchTask;  
            public DateTime ExpiresAt;      
        }

        private readonly Dictionary<string, CacheEntry> entries = new Dictionary<string, CacheEntry>();
        private readonly object locker = new object();

        private readonly TimeSpan ttl;
        private readonly Logger logger;

        public TtlCache(TimeSpan ttl, Logger logger)
        {
            this.ttl = ttl;
            this.logger = logger;
        }

        public Task<string> GetOrAddAsync(string key, Func<Task<string>> producer)
        {
            CacheEntry newEntry;

            lock (locker)
            {
                CacheEntry entry;
                if (entries.TryGetValue(key, out entry))
                {
                    if (!entry.FetchTask.IsCompleted)
                    {
                        logger.Log($"CACHE STAMPEDE za '{key}' -> cekam task koji vec pribavlja podatke (await)");
                        return entry.FetchTask;
                    }

                    if (entry.FetchTask.IsCompletedSuccessfully && entry.ExpiresAt > DateTime.Now)
                    {
                        logger.Log($"CACHE HIT za '{key}' (nema API poziva)");
                        return entry.FetchTask;
                    }

                    entries.Remove(key);
                    logger.Log($"Unos za '{key}' je istekao i uklonjen iz kesa");
                }

                logger.Log($"CACHE MISS za '{key}' -> pokrecem task koji pribavlja sa API-ja");

                newEntry = new CacheEntry();
                newEntry.ExpiresAt = DateTime.MaxValue;   
                newEntry.FetchTask = Task.Run(producer);  
                entries[key] = newEntry;
            }

            newEntry.FetchTask.ContinueWith(task => OnFetchCompleted(key, newEntry, task));

            return newEntry.FetchTask;
        }

        private void OnFetchCompleted(string key, CacheEntry entry, Task<string> task)
        {
            lock (locker)
            {
                if (task.Status == TaskStatus.RanToCompletion)
                {
                    entry.ExpiresAt = DateTime.Now.Add(ttl);
                    logger.Log($"UPIS u kes za '{key}' (vazi do {entry.ExpiresAt:HH:mm:ss}, unosa u kesu: {entries.Count})");
                }
                else
                {
                    CacheEntry current;
                    if (entries.TryGetValue(key, out current) && current == entry)
                    {
                        entries.Remove(key);
                    }

                    logger.Log($"GRESKA pri pribavljanju '{key}': {task.Exception.GetBaseException().Message} -> unos uklonjen iz kesa");
                }
            }
        }
    }
}