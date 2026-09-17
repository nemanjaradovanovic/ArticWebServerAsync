using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
using ArtworkSearchServerAsync.Logging;
using ArtworkSearchServerAsync.Services;

namespace ArtworkSearchServerAsync.Server
{
    public class HttpServer
    {
        private readonly int port;
        private readonly int workerCount;

        private readonly HttpListener listener;
        private readonly RequestQueue queue;
        private readonly List<Task> workers;
        private Thread acceptorThread;

        private readonly TtlCache cache;
        private readonly ArtworkService artworkService;
        private readonly Logger logger;

        public HttpServer(int port, int workerCount, TtlCache cache, ArtworkService artworkService, Logger logger)
        {
            this.port = port;
            this.workerCount = workerCount;
            this.cache = cache;
            this.artworkService = artworkService;
            this.logger = logger;

            listener = new HttpListener();
            listener.Prefixes.Add($"http://localhost:{port}/");
            queue = new RequestQueue();
            workers = new List<Task>();
        }

        public void Start()
        {
            listener.Start();

            for (int i = 0; i < workerCount; i++)
            {
                int workerId = i + 1; 
                workers.Add(Task.Run(() => WorkerLoopAsync(workerId)));
            }

            acceptorThread = new Thread(AcceptorLoop);
            acceptorThread.Name = "Acceptor";
            acceptorThread.Start();

            logger.Log($"Server pokrenut na http://localhost:{port}/ sa {workerCount} radnickih taskova.");
        }

        private void AcceptorLoop()
        {
            while (true)
            {
                HttpListenerContext context;
                try
                {
                    context = listener.GetContext(); 
                }
                catch (Exception)
                {
                    break; 
                }

                int queued = queue.Enqueue(context);
                logger.Log($"Primljen zahtev {context.Request.HttpMethod} {context.Request.Url.PathAndQuery} -> u redu: {queued}");
            }
        }

        private async Task WorkerLoopAsync(int workerId)
        {
            while (true)
            {
                HttpListenerContext context = await queue.DequeueAsync(); 

                if (context == null)
                {
                    break; 
                }

                string request = $"{context.Request.HttpMethod} {context.Request.Url.PathAndQuery}";
                logger.Log($"[Task {workerId}] Pocinje obradu: {request}");
                Stopwatch stopwatch = Stopwatch.StartNew();

                await HandleRequestAsync(context).ContinueWith(task =>
                {
                    stopwatch.Stop();

                    if (task.Status == TaskStatus.RanToCompletion)
                    {
                        logger.Log($"[Task {workerId}] Zavrsen {request} -> status {task.Result}, trajanje {stopwatch.ElapsedMilliseconds} ms");
                    }
                    else if (task.IsFaulted)
                    {
                        logger.Log($"[Task {workerId}] Neocekivana greska za {request}: {task.Exception.GetBaseException().Message}");
                    }
                });
            }

            logger.Log($"[Task {workerId}] Zavrsava rad.");
        }

        private async Task<int> HandleRequestAsync(HttpListenerContext context)
        {
            try
            {
                if (context.Request.HttpMethod != "GET")
                {
                    string msg = artworkService.BuildMessagePage("Nedozvoljena metoda", "Server prihvata samo GET zahteve.");
                    return await WriteResponseAsync(context, 405, msg);
                }

                string path = context.Request.Url.AbsolutePath;

                if (path == "/")
                {
                    return await WriteResponseAsync(context, 200, artworkService.BuildHomePage());
                }

                if (path != "/search")
                {
                    string msg = artworkService.BuildMessagePage("Nepostojeća putanja", $"Putanja '{path}' ne postoji.");
                    return await WriteResponseAsync(context, 404, msg);
                }

                return await HandleSearchAsync(context);
            }
            catch (Exception ex)
            {
                logger.Log($"GRESKA u obradi zahteva: {ex.Message}");
                try
                {
                    string msg = artworkService.BuildMessagePage("Greška servera", "Došlo je do greške pri obradi zahteva. Pokušaj ponovo.");
                    return await WriteResponseAsync(context, 500, msg);
                }
                catch (Exception)
                {
                    context.Response.Abort();
                    return 500;
                }
            }
        }

        private async Task<int> HandleSearchAsync(HttpListenerContext context)
        {
            string q = context.Request.QueryString["q"];
            string artist = context.Request.QueryString["artist"];

            string mode;
            string term;

            if (!string.IsNullOrWhiteSpace(artist))
            {
                mode = "artist";
                term = artist.Trim();
            }
            else if (!string.IsNullOrWhiteSpace(q))
            {
                mode = "q";
                term = q.Trim();
            }
            else
            {
                string msg = artworkService.BuildMessagePage("Nedostaje parametar", "Zadaj parametar pretrage: /search?q=pojam ili /search?artist=ime.");
                return await WriteResponseAsync(context, 400, msg);
            }

            string key = mode + ":" + term.ToLowerInvariant();
            string apiUrl = artworkService.BuildApiUrl(mode, term);

            string json = await cache.GetOrAddAsync(key, () => artworkService.FetchAsync(apiUrl));

            JObject root = JObject.Parse(json);
            List<JToken> artworks = artworkService.GetRelevantArtworks(root);

            if (artworks.Count == 0)
            {
                string msg = artworkService.BuildMessagePage("Nema rezultata", $"Za zadatu pretragu ('{term}') nije pronađeno nijedno delo.");
                return await WriteResponseAsync(context, 404, msg);
            }

            return await WriteResponseAsync(context, 200, artworkService.BuildResultsPage(artworks, mode, term));
        }

        private async Task<int> WriteResponseAsync(HttpListenerContext context, int statusCode, string html)
        {
            byte[] buffer = Encoding.UTF8.GetBytes(html);
            context.Response.StatusCode = statusCode;
            context.Response.ContentType = "text/html; charset=utf-8";
            context.Response.ContentLength64 = buffer.Length;
            await context.Response.OutputStream.WriteAsync(buffer, 0, buffer.Length);
            context.Response.OutputStream.Close();
            return statusCode;
        }

        public async Task StopAsync()
        {
            logger.Log("Gasenje servera...");

            listener.Stop();         
            acceptorThread.Join();   

            queue.Close(workerCount); 

            foreach (Task worker in workers)
            {
                await worker;         
            }

            listener.Close();
            logger.Log("Server ugasen.");
        }
    }
}