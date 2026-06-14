namespace ArticWebServerAsync.Models
{
    // Predstavlja jedan unos u kes memoriji.
    // KLJUČNA RAZLIKA u odnosu na sinhroni projekat:
    // unos čuva Task<string>, a ne gotov string. Time se prirodno rešava
    // cache stampede - svi koji traže isti ključ dele isti Task i await-uju ga,
    // pa se stvarno dohvatanje (API poziv) izvršava tačno jednom.
    public class CacheEntry
    {
        // Task koji predstavlja (potencijalno još uvek tekuće) dohvatanje rezultata.
        public Task<string> DataTask { get; }

        // Vreme kreiranja unosa - osnova za TTL (vremensko isticanje).
        public DateTime CreatedAt { get; }

        public CacheEntry(Task<string> dataTask)
        {
            DataTask = dataTask;
            CreatedAt = DateTime.UtcNow;
        }

        // Proverava da li je unos istekao na osnovu zadatog TTL-a (u sekundama).
        public bool IsExpired(int ttlSeconds)
        {
            return (DateTime.UtcNow - CreatedAt).TotalSeconds > ttlSeconds;
        }

        // Dohvatanje je uspešno završeno i rezultat je spreman.
        public bool IsCompletedSuccessfully => DataTask.IsCompletedSuccessfully;

        // Dohvatanje je palo (greška) - takav unos treba ukloniti iz keša
        // da bi sledeći zahtev mogao da pokuša ponovo.
        public bool IsFaulted => DataTask.IsFaulted;
    }
}