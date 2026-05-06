using System.Collections.Concurrent;
using System.Diagnostics;
using System.Xml.Linq;

public class ProcessingSystem
{
    private readonly PriorityQueue<Job, int> _queue = new();
    private readonly object _lock = new();

    private readonly int _maxQueueSize;
    private readonly ConcurrentDictionary<Guid, TaskCompletionSource<int>> _results = new();
    private readonly ConcurrentDictionary<Guid, bool> _processed = new();

    private readonly List<Job> _activeJobs = new();

    private readonly ConcurrentBag<(JobType type, long durationMs, bool success)> _history = new();

    public event Func<Job, int, Task> JobCompleted;
    public event Func<Job, Task> JobFailed;

    public ProcessingSystem(int workerCount, int maxQueueSize)
    {
        _maxQueueSize = maxQueueSize;

        for (int i = 0; i < workerCount; i++)
        {
            Task.Run(WorkerLoop);
        }

        Task.Run(ReportLoop);
    }

    public JobHandle Submit(Job job)
    {
        lock (_lock)
        {
            if (_queue.Count >= _maxQueueSize)
                throw new Exception("Queue full");

            if (_results.TryGetValue(job.Id, out var existingTcs))
            {
                return new JobHandle
                {
                    Id = job.Id,
                    Result = existingTcs.Task
                };
            }

            var tcs = new TaskCompletionSource<int>();
            _results[job.Id] = tcs;

            _queue.Enqueue(job, job.Priority);
            _activeJobs.Add(job);

            Monitor.Pulse(_lock);

            return new JobHandle
            {
                Id = job.Id,
                Result = tcs.Task
            };
        }
    }

    private async Task WorkerLoop()
    {
        while (true)
        {
            Job job;

            lock (_lock)
            {
                while (_queue.Count == 0)
                    Monitor.Wait(_lock);

                job = _queue.Dequeue();
            }

            if (!_processed.TryAdd(job.Id, true)) // Ako je vec obradjen, preskoci
                continue;

            int retries = 0;
            bool success = false;

            while (retries < 3 && !success)
            {
                var sw = Stopwatch.StartNew();

                try
                {
                    var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2)); // uslov za obustavu izvrsavanje posla, odnosno ako predje 2s baca exception

                    var result = await ExecuteJob(job, cts.Token); // Izvrsavanje posla, ako predje 2s baca exception

                    sw.Stop(); // Zaustavljanje tajmera nakon izvrsavanja posla, ako se on uspesno izvrsi

                    _results[job.Id].TrySetResult(result); // Postavljanje rezultata u TaskCompletionSource, ako se posao uspesno izvrsi

                    _history.Add((job.Type, sw.ElapsedMilliseconds, true)); // Dodavanje zapisa u istoriju sa tipom posla, vremenom izvrsavanja i oznakom uspeha

                    lock (_lock)
                        _activeJobs.Remove(job); // Uklanjanje posla iz aktivnih poslova nakon uspesnog izvrsavanja

                    if (JobCompleted != null)
                        await JobCompleted.Invoke(job, result); // JobCompleted je event koji omogućava eksternim komponentama da reaguju na završetak posla, a Invoke poziva sve registrovane handler-e asinhrono

                    success = true; // Oznacavanje da je posao uspesno izvrsen, kako bi se izaslo iz petlje za ponovni pokusaj
                }
                catch
                {
                    sw.Stop();

                    retries++;

                    _history.Add((job.Type, sw.ElapsedMilliseconds, false));

                    if (retries >= 3)
                    {
                        _results[job.Id].TrySetException(new Exception("ABORT"));

                        if (JobFailed != null)
                            await JobFailed.Invoke(job); // JobFailed je event koji omogućava eksternim komponentama da reaguju na neuspeh posla, a Invoke poziva sve registrovane handler-e asinhrono
                            // Kada se iscrpe svi pokušaji izvršavanja, job se označava kao neuspešan kroz TaskCompletionSource i emituje se JobFailed event.
                    }
                }
            }
        }
    }

    private async Task<int> ExecuteJob(Job job, CancellationToken token)
    {
        switch (job.Type)
        {
            case JobType.IO:
                return await ExecuteIO(job.Payload, token);

            case JobType.Prime:
                return await ExecutePrime(job.Payload, token);

            default:
                throw new Exception("Unknown type");
        }
    }

    private Task<int> ExecuteIO(string payload, CancellationToken token)
    {
        int delay = int.Parse(payload.Split(':')[1].Replace("_", ""));

        return Task.Run(async () =>
        {
            await Task.Delay(delay, token);
            return new Random().Next(0, 100);
        }, token);
    }

    private Task<int> ExecutePrime(string payload, CancellationToken token)
    {
        var parts = payload.Split(',');

        int max = int.Parse(parts[0].Split(':')[1].Replace("_", ""));
        int threads = Math.Clamp(int.Parse(parts[1].Split(':')[1]), 1, 8);

        return Task.Run(() =>
        {
            int count = 0;

            Parallel.For(2, max + 1,
                new ParallelOptions { MaxDegreeOfParallelism = threads },
                i =>
                {
                    if (IsPrime(i))
                        Interlocked.Increment(ref count);
                });

            return count;
        }, token);
    }

    private bool IsPrime(int n)
    {
        if (n < 2) return false;

        for (int i = 2; i * i <= n; i++)
            if (n % i == 0)
                return false;

        return true;
    }

    private async Task ReportLoop()
    {
        while (true)
        {
            await Task.Delay(TimeSpan.FromMinutes(1)); // Pauza od 1 minut između generisanja izveštaja
            GenerateReport();
        }
    }

    private void GenerateReport()
    {
        var snapshot = _history.ToList();

        var grouped = snapshot
            .GroupBy(x => x.type)
            .Select(g => new
            {
                Type = g.Key,
                Count = g.Count(x => x.success),
                AvgTime = g.Where(x => x.success).DefaultIfEmpty()
                           .Average(x => x == default ? 0 : x.durationMs),
                Failed = g.Count(x => !x.success)
            })
            .OrderBy(x => x.Type)
            .ToList();

        var doc = new XElement("Report",
            new XAttribute("GeneratedAt", DateTime.Now),
            grouped.Select(g =>
                new XElement("JobType",
                    new XAttribute("Type", g.Type),
                    new XElement("Completed", g.Count),
                    new XElement("AverageTimeMs", (int)g.AvgTime),
                    new XElement("Failed", g.Failed)
                )
            )
        );

        string fileName = $"report_{DateTime.Now:yyyyMMdd_HHmmss}.xml";
        doc.Save(fileName);

        var files = Directory.GetFiles(Directory.GetCurrentDirectory(), "report_*.xml")
            .Select(f => new FileInfo(f))
            .OrderBy(f => f.CreationTime)
            .ToList();

        if (files.Count > 10)
        {
            var toDelete = files.Take(files.Count - 10);

            foreach (var file in toDelete)
                file.Delete();
        }
    }

    public IEnumerable<Job> GetTopJobs(int n)
    {
        lock (_lock)
        {
            return _queue.UnorderedItems
                .Select(x => x.Element)
                .OrderBy(j => j.Priority)
                .Take(n)
                .ToList();
        }
    }

    public Job GetJob(Guid id)
    {
        lock (_lock)
        {
            return _activeJobs.FirstOrDefault(j => j.Id == id);
        }
    }
}