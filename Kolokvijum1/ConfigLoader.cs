using System.Xml.Linq;

public static class ConfigLoader
{
    public static (int workers, int maxQueue, List<Job> jobs) Load(string path)
    {
        var doc = XDocument.Load(path);

        int workers = int.Parse(doc.Root.Element("WorkerCount").Value);
        int maxQueue = int.Parse(doc.Root.Element("MaxQueueSize").Value);

        var jobs = doc.Root.Element("Jobs")
            .Elements("Job")
            .Select(x => new Job
            {
                Type = Enum.Parse<JobType>(x.Attribute("Type").Value),
                Payload = x.Attribute("Payload").Value,
                Priority = int.Parse(x.Attribute("Priority").Value)
            })
            .ToList();

        return (workers, maxQueue, jobs);
    }
}