using ArticWebServerAsync.Models;
using ArticWebServerAsync.Utils;

namespace ArticWebServerAsync.Services
{
    // Thread-safe kes servis sa vremenskim isticanjem (TTL strategija).
    //
    // Rešenje cache stampede problema (task-bazirano):
    // umesto da držimo poseban skup "u obradi" i blokiramo niti sa Monitor.Wait,
    // u keš odmah upisujemo Task<string> koji predstavlja dohvatanje.
    // Svi koji u međuvremenu traže isti ključ dobiju ISTI Task i samo ga await-uju.
    // Tako se stvarno dohvatanje (API poziv) izvršava tačno jednom.
    public class CacheService
    {
        private readonly int _ttlSeconds;

        // Deljeni resurs: rečnik keširanih unosa. Pristup je zaštićen _cacheLock-om.
        private readonly Dictionary<string, CacheEntry> _cache = new Dictionary<string, CacheEntry>();

        // Jedan lock za sve operacije nad kešom. Kritična sekcija je KRATKA -
        // u njoj se NE await-uje; await (mrežni poziv) se dešava izvan lock-a.
        private readonly object _cacheLock = new object();

        public CacheService(int ttlSeconds = 60)
        {
            _ttlSeconds = ttlSeconds;
        }

        // Vraća Task<string> sa rezultatom za dati ključ.
        // - Ako postoji validan unos (u toku ili uspešno završen i neistekao) -> vraća postojeći Task.
        // - U suprotnom -> pokreće novo dohvatanje preko factory(), upisuje ga u keš i vraća.
        // factory se poziva NAJVIŠE jednom po ključu (zaštićeno lock-om) = rešen cache stampede.
        public Task<string> GetOrAddAsync(string key, Func<Task<string>> factory)
        {
            lock (_cacheLock)
            {
                if (_cache.TryGetValue(key, out CacheEntry? entry))
                {
                    if (entry.IsFaulted)
                    {
                        // Prethodno dohvatanje je palo - uklanjamo i pokušavamo ponovo.
                        _cache.Remove(key);
                        Logger.LogCache($"FAULTED unos za '{key}' uklonjen, pokušavam ponovo");
                    }
                    else if (entry.IsCompletedSuccessfully && entry.IsExpired(_ttlSeconds))
                    {
                        // Unos je istekao (TTL) - uklanjamo i osvežavamo.
                        _cache.Remove(key);
                        Logger.LogCache($"EXPIRED unos za '{key}' uklonjen iz keša");
                    }
                    else
                    {
                        // Validan unos: ili je u toku (pridružujemo se), ili je svež HIT.
                        if (entry.DataTask.IsCompleted)
                            Logger.LogCache($"HIT za ključ: '{key}'");
                        else
                            Logger.LogCache($"JOIN - ključ '{key}' se već dohvata, pridružujem se istom Task-u");

                        return entry.DataTask;
                    }
                }

                // Nema validnog unosa - mi pokrećemo dohvatanje.
                // factory() pokreće async operaciju i vraća Task koji JOŠ NIJE završen
                // (do prvog await-a unutra). Mi izlazimo iz lock-a i vraćamo taj Task.
                Logger.LogCache($"MISS za ključ: '{key}', pokrećem novo dohvatanje");
                Task<string> dataTask = factory();
                _cache[key] = new CacheEntry(dataTask);

                // KONTINUACIJA (ContinueWith): propratna radnja nezavisna od glavnog toka.
                // Kad se dohvatanje završi, čistimo keš ako je palo i logujemo ishod.
                // Pokreće se na thread-pool niti (TaskScheduler.Default).
                dataTask.ContinueWith(t =>
                {
                    if (t.IsFaulted)
                    {
                        lock (_cacheLock)
                        {
                            // Uklanjamo samo ako je i dalje TAJ isti unos (zaštita od trke).
                            if (_cache.TryGetValue(key, out CacheEntry? current) && current.DataTask == t)
                                _cache.Remove(key);
                        }
                        string msg = t.Exception?.GetBaseException().Message ?? "nepoznata greška";
                        Logger.LogTask($"Dohvatanje za '{key}' PALO, unos uklonjen iz keša (moguć ponovni pokušaj). Greška: {msg}");
                    }
                    else if (t.IsCompletedSuccessfully)
                    {
                        Logger.LogTask($"Dohvatanje za '{key}' uspešno završeno, rezultat keširan. Validnih unosa: {GetValidCount()}");
                    }
                }, TaskScheduler.Default);

                return dataTask;
            }
        }

        // Broj trenutno keširanih, uspešno završenih i još uvek važećih unosa.
        public int GetValidCount()
        {
            lock (_cacheLock)
            {
                return _cache.Count(kvp =>
                    kvp.Value.IsCompletedSuccessfully && !kvp.Value.IsExpired(_ttlSeconds));
            }
        }
    }
}