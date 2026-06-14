using ArticWebServerAsync.Server;
using ArticWebServerAsync.Utils;

namespace ArticWebServerAsync
{
    internal class Program
    {
        static void Main(string[] args)
        {
            // Konfiguracija servera
            string prefix = "http://localhost:8080/";
            int workerCount = 4;       // Broj consumer taskova = broj paralelnih obrada
            int cacheTtlSeconds = 60;  // TTL keš unosa u sekundama (vremensko isticanje)

            Logger.Log("=== Art Institute of Chicago - Async Web Server ===");
            Logger.Log($"Konfiguracija: workerCount={workerCount}, cacheTTL={cacheTtlSeconds}s");

            HttpServer server = new HttpServer(prefix, workerCount, cacheTtlSeconds);

            // Ctrl+C za čisto gašenje
            Console.CancelKeyPress += (sender, e) =>
            {
                e.Cancel = true;
                Logger.Log("Primljen signal za gašenje...");
                server.Stop();
            };

            try
            {
                server.Start(); // Blokira dok server radi (accept nit drži glavnu nit preko Join)
            }
            catch (Exception ex)
            {
                Logger.LogError($"Greška pri pokretanju servera: {ex.Message}");
                Logger.LogError("Napomena: pokrenite kao Administrator ili proverite da li je port 8080 slobodan.");
            }
        }
    }
}