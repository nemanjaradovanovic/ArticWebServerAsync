using System.Net;
using System.Text;
using System.Web;
using ArticWebServerAsync.Services;
using ArticWebServerAsync.Utils;

namespace ArticWebServerAsync.Server
{
    // HTTP server: prijem zahteva radi klasična nit, obradu rade taskovi.
    //  - Prijem: HttpListener.GetContext() u dedikovanoj niti (dugotrajna blokirajuća
    //    accept petlja - task tu nema smisla, pa zadržavamo klasičnu nit).
    //  - Obrada: kontrolisan broj consumer TASKOVA koji await-uju zahteve iz deljenog reda.
    //  - Sinhronizacija reda: lock (kritična sekcija) + SemaphoreSlim kao async signal
    //    (zamena za Monitor.Wait/Pulse iz sinhronog projekta).
    public class HttpServer
    {
        private readonly HttpListener _listener;
        private readonly CacheService _cacheService;
        private readonly ArticSearchService _searchService;

        // Deljena struktura: red pristiglih zahteva. Pristup je kritična sekcija (_queueLock).
        private readonly Queue<HttpListenerContext> _requestQueue = new Queue<HttpListenerContext>();
        private readonly object _queueLock = new object();

        // Async signal "ima stavki u redu". Producer (accept nit) -> Release(),
        // consumer taskovi -> await WaitAsync(). Zamena za Monitor.Pulse/Wait.
        private readonly SemaphoreSlim _itemsAvailable = new SemaphoreSlim(0);

        // Broj paralelnih obrada = broj consumer taskova.
        private readonly int _workerCount;

        // Klasična nit za prijem zahteva.
        private Thread? _acceptThread;

        // Consumer taskovi koji obrađuju zahteve.
        private readonly List<Task> _workers = new List<Task>();

        private readonly CancellationTokenSource _cts = new CancellationTokenSource();
        private volatile bool _isRunning = false;

        // Brojač trenutno aktivnih obrada (stanje sistema) - menja se atomično (Interlocked).
        private int _activeProcessing = 0;

        public HttpServer(string prefix, int workerCount = 4, int cacheTtlSeconds = 60)
        {
            _listener = new HttpListener();
            _listener.Prefixes.Add(prefix);
            _workerCount = workerCount;
            _cacheService = new CacheService(cacheTtlSeconds);
            _searchService = new ArticSearchService();
        }

        public void Start()
        {
            _listener.Start();
            _isRunning = true;

            Logger.Log($"Server pokrenut. Sluša na: {string.Join(", ", _listener.Prefixes)}");
            Logger.Log($"Broj consumer taskova (paralelnih obrada): {_workerCount}");
            Logger.Log("Primeri poziva:");
            Logger.Log("  http://localhost:8080/search?q=cats");
            Logger.Log("  http://localhost:8080/search?q=monet&author=true");

            // Obrada = taskovi: pokrećemo kontrolisan broj consumer taskova.
            for (int i = 0; i < _workerCount; i++)
            {
                int id = i + 1;
                _workers.Add(Task.Run(() => ConsumerLoopAsync(id, _cts.Token)));
            }

            // Prijem = klasična nit (accept petlja je dugotrajna blokirajuća operacija).
            _acceptThread = new Thread(AcceptLoop) { IsBackground = true, Name = "AcceptThread" };
            _acceptThread.Start();

            // Glavna nit čeka dok accept nit radi (server blokira dok ne dođe gašenje).
            _acceptThread.Join();
        }

        // KLASIČNA NIT: prima zahteve i smešta ih u deljeni red.
        private void AcceptLoop()
        {
            Logger.Log("Accept nit pokrenuta (klasična nit za prijem zahteva).");
            while (_isRunning)
            {
                try
                {
                    HttpListenerContext context = _listener.GetContext(); // blokirajuće
                    Logger.Log($"Primljen zahtev: {context.Request.Url}");

                    // Kritična sekcija: upis u deljeni red.
                    lock (_queueLock)
                    {
                        _requestQueue.Enqueue(context);
                    }
                    _itemsAvailable.Release(); // signal: jedna nova stavka (budi jedan consumer)
                }
                catch (HttpListenerException)
                {
                    break; // listener zaustavljen pri gašenju
                }
                catch (Exception ex)
                {
                    Logger.LogError($"Greška pri primanju zahteva: {ex.Message}");
                }
            }
            Logger.Log("Accept nit zaustavljena.");
        }

        // CONSUMER TASK: asinhrono uzima i obrađuje zahteve iz reda.
        private async Task ConsumerLoopAsync(int workerId, CancellationToken token)
        {
            Logger.LogTask($"Consumer task #{workerId} pokrenut i čeka na zahteve...");
            while (!token.IsCancellationRequested)
            {
                HttpListenerContext? context = null;
                try
                {
                    // Async čekanje na stavku - NE blokira nit (za razliku od Monitor.Wait).
                    await _itemsAvailable.WaitAsync(token);

                    // Kritična sekcija: preuzimanje iz deljenog reda.
                    lock (_queueLock)
                    {
                        if (_requestQueue.Count > 0)
                            context = _requestQueue.Dequeue();
                    }
                }
                catch (OperationCanceledException)
                {
                    break; // gašenje
                }

                if (context == null)
                    continue;

                int active = Interlocked.Increment(ref _activeProcessing);
                Logger.LogTask($"Consumer #{workerId} preuzeo zahtev. Aktivnih obrada: {active}/{_workerCount}");

                try
                {
                    await ProcessRequestAsync(context);
                }
                catch (Exception ex)
                {
                    Logger.LogError($"Greška pri obradi (consumer #{workerId}): {ex.Message}");
                    try
                    {
                        await SendHtmlResponseAsync(context, 500,
                            ArticSearchService.BuildErrorHtml("Interna greška servera."));
                    }
                    catch { }
                }
                finally
                {
                    Interlocked.Decrement(ref _activeProcessing);
                }
            }
            Logger.LogTask($"Consumer task #{workerId} zaustavljen.");
        }

        // Asinhrona obrada jednog HTTP zahteva.
        private async Task ProcessRequestAsync(HttpListenerContext context)
        {
            string path = context.Request.Url?.AbsolutePath ?? "/";
            string? rawQuery = context.Request.Url?.Query;
            Logger.Log($"Obrada zahteva: {path}{rawQuery}");

            if (path == "/search")
                await HandleSearchRequestAsync(context);
            else if (path == "/stamp-test")                      // <-- NOVA LINIJA
                await SendStampTestPageAsync(context);            // <-- NOVA LINIJA
            else if (path == "/")
                await SendHomeResponseAsync(context);
            else
                await SendHtmlResponseAsync(context, 404,
                    ArticSearchService.BuildErrorHtml($"Putanja '{path}' nije podržana. Koristite /search?q=..."));
        }

        // Pretraga: keš preko deljenog Task-a (rešen cache stampede), pa formatiranje odgovora.
        private async Task HandleSearchRequestAsync(HttpListenerContext context)
        {
            var queryParams = HttpUtility.ParseQueryString(context.Request.Url?.Query ?? "");
            string? q = queryParams["q"];
            bool isAuthorSearch = queryParams["author"] == "true";

            if (string.IsNullOrWhiteSpace(q))
            {
                await SendHtmlResponseAsync(context, 400,
                    ArticSearchService.BuildErrorHtml("Parametar 'q' je obavezan. Primer: /search?q=cats"));
                return;
            }

            // Opcioni parametar 'limit' - koliko rezultata vratiti. Default 10.
            // Validacija: ako nije validan broj ili je van opsega, vraćamo se na bezbedne granice.
            int limit = 10;
            string? limitParam = queryParams["limit"];
            if (!string.IsNullOrWhiteSpace(limitParam))
            {
                if (int.TryParse(limitParam, out int parsedLimit))
                {
                    // ARTIC dozvoljava najviše 100 po stranici; ispod 1 nema smisla.
                    limit = Math.Clamp(parsedLimit, 1, 100);
                }
                else
                {
                    await SendHtmlResponseAsync(context, 400,
                        ArticSearchService.BuildErrorHtml($"Parametar 'limit' mora biti broj. Dobijeno: <b>{limitParam}</b>"));
                    return;
                }
            }

            // Opcioni 'delay' (ms) - SAMO za demonstraciju stampede. Default 0 (bez kašnjenja).
            int delayMs = 0;
            string? delayParam = queryParams["delay"];
            if (!string.IsNullOrWhiteSpace(delayParam) && int.TryParse(delayParam, out int parsedDelay))
            {
                delayMs = Math.Clamp(parsedDelay, 0, 10000); // najviše 10s, da se ne zaglavi
            }

            // Keš ključ MORA da uključi i limit - različit limit = različit rezultat = drugi unos u kešu.
            string cacheKey = isAuthorSearch ? $"author:{q}:{limit}" : $"fulltext:{q}:{limit}";
            Logger.Log($"Upit: '{q}', tip: {(isAuthorSearch ? "autor" : "full-text")}, keš ključ: '{cacheKey}'");

            try
            {
                // GetOrAddAsync vraća deljeni Task<string>. Ako neko već dohvata isti ključ,
                // dobijamo ISTI task i samo ga await-ujemo => API poziv se izvrši jednom (anti-stampede).
                Task<string> resultTask = _cacheService.GetOrAddAsync(
                    cacheKey,
                    () => _searchService.SearchAsync(q, isAuthorSearch, limit, delayMs));

                string jsonResult = await resultTask;

                var parsed = Newtonsoft.Json.Linq.JObject.Parse(jsonResult);
                var data = parsed["data"];
                if (data == null || !data.HasValues)
                {
                    await SendHtmlResponseAsync(context, 404,
                        ArticSearchService.BuildErrorHtml($"Nisu pronađena umetnička dela za upit: <b>{q}</b>"));
                    return;
                }

                string html = ArticSearchService.FormatAsHtml(jsonResult, q);
                await SendHtmlResponseAsync(context, 200, html);
            }
            catch (HttpRequestException ex)
            {
                Logger.LogError($"Greška pri pozivanju ARTIC API-ja za '{q}': {ex.Message}");
                await SendHtmlResponseAsync(context, 502,
                    ArticSearchService.BuildErrorHtml($"Greška pri komunikaciji sa ARTIC API-jem: {ex.Message}"));
            }
            catch (Exception ex)
            {
                Logger.LogError($"Neočekivana greška za '{q}': {ex.Message}");
                await SendHtmlResponseAsync(context, 500,
                    ArticSearchService.BuildErrorHtml($"Interna greška servera: {ex.Message}"));
            }
        }

        // Asinhrono slanje HTML odgovora (I/O - upis u izlazni stream).
        private async Task SendHtmlResponseAsync(HttpListenerContext context, int statusCode, string html)
        {
            byte[] buffer = Encoding.UTF8.GetBytes(html);
            context.Response.StatusCode = statusCode;
            context.Response.ContentType = "text/html; charset=utf-8";
            context.Response.ContentLength64 = buffer.Length;
            await context.Response.OutputStream.WriteAsync(buffer, 0, buffer.Length);
            context.Response.OutputStream.Close();
        }

        private async Task SendHomeResponseAsync(HttpListenerContext context)
        {
            string html = BuildHomeHtml("Async Web Server (taskovi + async/await)");
            await SendHtmlResponseAsync(context, 200, html);
        }

        // Gradi HTML pocetne stranice. Izdvojeno u zasebnu metodu radi preglednosti.
        private string BuildHomeHtml(string subtitle)
        {
            return $@"<!DOCTYPE html>
<html><head><meta charset='utf-8'><title>ARTIC Web Server</title>
<style>
body{{font-family:Arial,sans-serif;margin:0;background:#f5f5f5;color:#222;}}
.wrap{{max-width:820px;margin:0 auto;padding:30px 20px 60px;}}
h1{{color:#8B0000;margin-bottom:4px;}}
.sub{{color:#777;margin-top:0;font-style:italic;}}
h2{{color:#8B0000;margin-top:34px;border-bottom:2px solid #eee;padding-bottom:6px;}}
.card{{background:white;padding:16px 20px;margin:12px 0;border-radius:8px;box-shadow:0 2px 4px rgba(0,0,0,0.08);}}
a{{color:#8B0000;text-decoration:none;}}
a:hover{{text-decoration:underline;}}
code{{background:#eee;padding:2px 6px;border-radius:4px;font-size:14px;}}
table{{border-collapse:collapse;width:100%;background:white;border-radius:8px;overflow:hidden;box-shadow:0 2px 4px rgba(0,0,0,0.08);}}
th,td{{text-align:left;padding:10px 14px;border-bottom:1px solid #eee;font-size:14px;vertical-align:top;}}
th{{background:#8B0000;color:white;}}
.ex{{display:block;margin:6px 0;}}
.note{{background:#fff8e6;border-left:4px solid #e0a800;padding:10px 14px;border-radius:4px;font-size:14px;}}
.btn{{display:inline-block;background:#8B0000;color:white;padding:10px 18px;border-radius:8px;margin-top:6px;}}
ul{{font-size:14px;}} li{{margin:4px 0;}}
</style></head><body><div class='wrap'>

<h1>Art Institute of Chicago - Web Server</h1>
<p class='sub'>{subtitle}</p>

<div class='card'>
Ovaj server pretrazuje kolekciju umetnickih dela muzeja
<b>Art Institute of Chicago</b> preko njihovog javnog API-ja. Posaljes pojam za
pretragu, a server vrati listu dela koja mu odgovaraju, formatiranu kao web stranica.
Svi zahtevi se salju <b>GET</b> metodom.
</div>

<h2>Kako se pretražuje</h2>
<div class='card'>
Osnovni oblik poziva je:
<p><code>http://localhost:8080/search?q=POJAM</code></p>
Gde je <code>POJAM</code> ono što tražite (npr. <code>cats</code>, <code>monet</code>,
<code>samurai</code>). Može se pretražiti <b>bilo šta</b>. Primeri iznad su samo predlozi.
Razmak u pojmu se pise kao <code>+</code> (npr. <code>q=claude+monet</code>).
</div>

<h2>Parametri</h2>
<table>
<tr><th>Parametar</th><th>Obavezan?</th><th>Sta radi</th></tr>
<tr><td><code>q</code></td><td>Da</td>
    <td>Pojam za pretragu. Bez njega server vraća gresku 400.</td></tr>
<tr><td><code>author</code></td><td>Ne</td>
    <td>Ako stavite <code>author=true</code>, pretraga ide po <b>autoru</b> (imenu umetnika).
        Bez njega je podrazumevana <b>full-text</b> pretraga (trazi pojam svuda - naslov, opis, autor...).</td></tr>
<tr><td><code>limit</code></td><td>Ne</td>
    <td>Koliko rezultata vratiti (1-100). Podrazumevano <b>10</b>. Npr. <code>limit=25</code>.</td></tr>
<tr><td><code>delay</code></td><td>Ne</td>
    <td>Vestacko kasnjenje u milisekundama, <b>samo za demonstraciju</b>.
        U običnoj pretrazi se ne koristi.</td></tr>
</table>

<h2>Primeri (klikabilni)</h2>
<div class='card'>
<a class='ex' href='/search?q=cats'>&#9656; Full-text: <code>/search?q=cats</code></a>
<a class='ex' href='/search?q=monet'>&#9656; Full-text: <code>/search?q=monet</code></a>
<a class='ex' href='/search?q=claude+monet&author=true'>&#9656; Po autoru: <code>/search?q=claude+monet&author=true</code></a>
<a class='ex' href='/search?q=picasso&author=true'>&#9656; Po autoru: <code>/search?q=picasso&author=true</code></a>
<a class='ex' href='/search?q=japanese+print&limit=20'>&#9656; Sa limitom: <code>/search?q=japanese+print&limit=20</code></a>
<a class='ex' href='/search?q=qwertzuiop123'>&#9656; Bez rezultata (greska 404): <code>/search?q=qwertzuiop123</code></a>
</div>

<div class='note'>
<b>Šta ako dela ne postoje?</b> Ako za Vaš pojam nema rezultata, server vraca
poruku o gresci (404). Neće pasti niti se zaglaviti. 
</div>

<h2>Test: zastita od cache stampede</h2>
<div class='card'>
Posebna stranica koja šalje vise istovremenih zahteva za isti pojam i pokazuje da
server tada ode na API <b>samo jednom</b>, dok ostali sačekaju isti rezultat.
<br><a class='btn' href='/stamp-test'>Otvori stampede test &rarr;</a>
</div>



</div></body></html>";
        }

        // Test stranica za demonstraciju cache stampede zaštite.
        // Ispaljuje N paralelnih zahteva za ISTI (nasumičan, nov) upit i prikazuje rezime.
        // Dokaz da je "obrada izvršena samo jednom" se čita iz KONZOLE servera (1x MISS, ostalo JOIN).
        private async Task SendStampTestPageAsync(HttpListenerContext context)
        {
            string html = @"<!DOCTYPE html>
<html><head><meta charset='utf-8'><title>Cache Stampede Test</title>
<style>
body{font-family:Arial,sans-serif;margin:40px;background:#f5f5f5;}
h1{color:#8B0000;}
button{background:#8B0000;color:white;border:none;padding:12px 20px;border-radius:8px;font-size:16px;cursor:pointer;}
button:disabled{background:#999;cursor:not-allowed;}
.box{background:white;padding:20px;margin:15px 0;border-radius:8px;box-shadow:0 2px 4px rgba(0,0,0,0.1);}
.ok{color:#0a7d28;font-weight:bold;}
.row{margin:6px 0;}
input{padding:8px;font-size:15px;}
code{background:#eee;padding:2px 6px;border-radius:4px;}
</style></head><body>
<h1>Cache Stampede - test (async projekat)</h1>
<div class='box'>
  <div class='row'>Pojam za pretragu:
    <input type='text' id='term' value='monet' style='width:200px'></div>
  <div class='row'>Broj istovremenih zahteva:
    <input type='number' id='count' value='6' min='2' max='50' style='width:80px'></div>
  <div class='row'><button id='btn' onclick='runTest()'>Pokreni test</button></div>
</div>
<div class='box' id='result'>Klikni dugme da pokrenes test.</div>
<script>
function runTest() {
  var btn = document.getElementById('btn');
  var res = document.getElementById('result');
  var n = parseInt(document.getElementById('count').value) || 6;
  var q = (document.getElementById('term').value || 'monet').trim();
  btn.disabled = true;
  res.innerHTML = 'Saljem ' + n + ' istovremenih zahteva za pojam <code>' + q + '</code> ...';

  var t0 = performance.now();
  var calls = [];
  for (var i = 0; i < n; i++) {
    calls.push(fetch('/search?q=' + encodeURIComponent(q) + '&_n=' + i + '&delay=3000', { cache: 'no-store' })
      .then(function(r){ return r.status; }));
  }
  Promise.all(calls).then(function(statuses){
    var t1 = performance.now();
    var ok = statuses.filter(function(s){ return s === 200; }).length;
    var sec = ((t1 - t0) / 1000).toFixed(2);
    res.innerHTML =
      '<div class=""row"">Pojam: <code>' + q + '</code></div>' +
      '<div class=""row"">Poslato istovremeno: <b>' + n + '</b> zahteva</div>' +
      '<div class=""row"">Vreme: <b>' + sec + ' s</b></div>' +
      '<div class=""row ok"">' + ok + '/' + n + ' zahteva vratilo status 200</div>' +
      '<div class=""row"">&rarr; Pogledaj konzolu servera: <b>1x MISS</b>, ostalo <b>JOIN</b> pa <b>HIT</b>.</div>';
    btn.disabled = false;
  });
}
</script>
</body></html>";
            await SendHtmlResponseAsync(context, 200, html);
        }

        public void Stop()
        {
            _isRunning = false;
            _cts.Cancel();      // budi consumer taskove iz await WaitAsync
            _listener.Stop();   // prekida GetContext u accept niti
            Logger.Log("Server zaustavljen.");
        }
    }
}