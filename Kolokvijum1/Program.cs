
class Program
{
    static async Task Main()
    {

        Console.WriteLine("Program started");
        var (workers, maxQueue, jobs) = ConfigLoader.Load(@"C:\Users\luca\Desktop\PSUSU\klk1\OneDrive_1_5-4-2026\Kolokvijum1\Kolokvijum1\SystemConfig.xml");

        var system = new ProcessingSystem(workers, maxQueue);

        system.JobCompleted += Logger.OnCompleted;
        system.JobFailed += Logger.OnFailed;

        foreach (var job in jobs)
            system.Submit(job);

        for (int i = 0; i < workers; i++)
        {
            Task.Run(async () =>
            {
                var rand = new Random();

                while (true)
                {
                    await Task.Delay(rand.Next(500, 2000));

                    var isIO = rand.Next(100) < 40;

                    var job = new Job
                    {
                        Type = rand.Next(2) == 0 ? JobType.IO : JobType.Prime,
                        Payload = isIO
                        ? $"delay:{rand.Next(200, 1800)}"
                        : $"numbers:{rand.Next(5000, 20000)},threads:{rand.Next(1, 4)}"
                    };

                    try
                    {
                        system.Submit(job);
                    }
                    catch
                    {

                    }
                }
            });
        }

        Console.ReadLine();
    }
}