public static class Logger
{
    private static readonly string file = "log.txt";

    static Logger()
    {
        if (File.Exists(file))
            File.Delete(file);
    }

    public static async Task OnCompleted(Job job, int result)
    {
        string line = $"{DateTime.Now} COMPLETED {job.Id} Result={result}";
        Console.WriteLine(line);
        await File.AppendAllTextAsync(file, line + Environment.NewLine);
    }

    public static async Task OnFailed(Job job)
    {
        string line = $"{DateTime.Now} FAILED {job.Id} ABORT";
        Console.WriteLine(line);
        await File.AppendAllTextAsync(file, line + Environment.NewLine);
    }
}