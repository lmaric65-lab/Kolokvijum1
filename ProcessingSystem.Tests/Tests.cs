namespace Kolokvijum1
{
    using System;
    using System.Linq;
    using System.Threading.Tasks;
    using Xunit;

    public class Tests
    {
        private ProcessingSystem CreateSystem()
        {
            return new ProcessingSystem(workerCount: 2, maxQueueSize: 10);
        }

        [Fact]
        public async Task Submit_PrimeJob_ReturnsResult()
        {
            var system = CreateSystem();

            var job = new Job
            {
                Type = JobType.Prime,
                Payload = "numbers:1000,threads:2",
                Priority = 1
            };

            var handle = system.Submit(job);
            var result = await handle.Result;

            Assert.True(result > 0);
        }

        [Fact]
        public async Task Submit_IOJob_ReturnsResult()
        {
            var system = CreateSystem();

            var job = new Job
            {
                Type = JobType.IO,
                Payload = "delay:500",
                Priority = 1
            };

            var handle = system.Submit(job);
            var result = await handle.Result;

            Assert.InRange(result, 0, 100);
        }

        [Fact]
        public async Task Job_ShouldFail_AfterRetries()
        {
            var system = CreateSystem();

            var job = new Job
            {
                Type = JobType.IO,
                Payload = "delay:5000",
                Priority = 1
            };

            var handle = system.Submit(job);

            await Assert.ThrowsAsync<Exception>(async () => await handle.Result);
        }

        [Fact]
        public async Task SameJob_ShouldNotExecuteTwice()
        {
            var system = CreateSystem();

            var id = Guid.NewGuid();

            var job1 = new Job
            {
                Id = id,
                Type = JobType.IO,
                Payload = "delay:200",
                Priority = 1
            };

            var job2 = new Job
            {
                Id = id,
                Type = JobType.IO,
                Payload = "delay:200",
                Priority = 1
            };

            var handle1 = system.Submit(job1);
            var handle2 = system.Submit(job2);

            var result1 = await handle1.Result;
            var result2 = await handle2.Result;

            Assert.Equal(result1, result2);
        }

        [Fact]
        public void Queue_ShouldReject_WhenFull()
        {
            var system = new ProcessingSystem(workerCount: 0, maxQueueSize: 1);

            var job1 = new Job
            {
                Type = JobType.IO,
                Payload = "delay:1000",
                Priority = 1
            };

            var job2 = new Job
            {
                Type = JobType.IO,
                Payload = "delay:1000",
                Priority = 1
            };

            system.Submit(job1);

            Assert.Throws<Exception>(() => system.Submit(job2));
        }
        [Fact]
        public void GetTopJobs_ShouldReturnHighestPriority()
        {
            var system = new ProcessingSystem(workerCount: 0, maxQueueSize: 10);

            var job1 = new Job { Type = JobType.IO, Payload = "delay:500", Priority = 5 };
            var job2 = new Job { Type = JobType.IO, Payload = "delay:500", Priority = 1 };
            var job3 = new Job { Type = JobType.IO, Payload = "delay:500", Priority = 3 };

            system.Submit(job1);
            system.Submit(job2);
            system.Submit(job3);

            var top = system.GetTopJobs(2).ToList();

            Assert.Equal(2, top.Count);
            Assert.Equal(1, top[0].Priority);
            Assert.Equal(3, top[1].Priority);
        }

        [Fact]
        public void GetJob_ShouldReturnCorrectJob()
        {
            var system = CreateSystem();

            var job = new Job
            {
                Type = JobType.IO,
                Payload = "delay:500",
                Priority = 1
            };

            system.Submit(job);

            var found = system.GetJob(job.Id);

            Assert.NotNull(found);
            Assert.Equal(job.Id, found.Id);
        }

        [Fact]
        public async Task JobFailed_Event_ShouldBeTriggered()
        {
            var system = new ProcessingSystem(workerCount: 1, maxQueueSize: 10);

            bool failedCalled = false;

            system.JobFailed += (job) =>
            {
                failedCalled = true;
                return Task.CompletedTask;
            };

            var job = new Job
            {
                Type = JobType.IO,
                Payload = "delay:5000",
                Priority = 1
            };

            var handle = system.Submit(job);

            await Assert.ThrowsAsync<Exception>(() => handle.Result);

            Assert.True(failedCalled);
        }

        [Fact]
        public async Task Prime_ShouldClampThreadCount()
        {
            var system = new ProcessingSystem(workerCount: 1, maxQueueSize: 10);

            var job = new Job
            {
                Type = JobType.Prime,
                Payload = "numbers:10000,threads:100",
                Priority = 1
            };

            var handle = system.Submit(job);
            var result = await handle.Result;

            Assert.True(result > 0);
        }

        [Fact]
        public void GetJob_ShouldReturnNull_WhenNotFound()
        {
            var system = new ProcessingSystem(workerCount: 0, maxQueueSize: 10);

            var result = system.GetJob(Guid.NewGuid());

            Assert.Null(result);
        }

        [Fact]
        public void GetTopJobs_ShouldReturnEmpty_WhenNoJobs()
        {
            var system = new ProcessingSystem(workerCount: 0, maxQueueSize: 10);

            var result = system.GetTopJobs(5);

            Assert.Empty(result);
        }

        [Fact]
        public async Task JobCompleted_Event_ShouldBeTriggered()
        {
            var system = new ProcessingSystem(workerCount: 1, maxQueueSize: 10);

            bool completedCalled = false;

            system.JobCompleted += (job, result) =>
            {
                completedCalled = true;
                return Task.CompletedTask;
            };

            var job = new Job
            {
                Type = JobType.IO,
                Payload = "delay:200",
                Priority = 1
            };

            var handle = system.Submit(job);
            await handle.Result;

            await Task.Delay(100);

            Assert.True(completedCalled);
        }

        [Fact]
        public async Task Queue_ShouldAccept_AfterProcessing()
        {
            var system = new ProcessingSystem(workerCount: 1, maxQueueSize: 1);

            var job1 = new Job
            {
                Type = JobType.IO,
                Payload = "delay:200",
                Priority = 1
            };

            var job2 = new Job
            {
                Type = JobType.IO,
                Payload = "delay:200",
                Priority = 1
            };

            var handle1 = system.Submit(job1);

            await handle1.Result;

            var handle2 = system.Submit(job2);

            var result = await handle2.Result;

            Assert.InRange(result, 0, 100);
        }

        [Fact]
        public async Task Prime_ShouldHandle_SmallInput()
        {
            var system = new ProcessingSystem(workerCount: 1, maxQueueSize: 10);

            var job = new Job
            {
                Type = JobType.Prime,
                Payload = "numbers:2,threads:1",
                Priority = 1
            };

            var handle = system.Submit(job);
            var result = await handle.Result;

            Assert.Equal(1, result);
        }

        [Fact]
        public async Task IO_ShouldParse_UnderscorePayload()
        {
            var system = new ProcessingSystem(workerCount: 1, maxQueueSize: 10);

            var job = new Job
            {
                Type = JobType.IO,
                Payload = "delay:1_000",
                Priority = 1
            };

            var handle = system.Submit(job);
            var result = await handle.Result;

            Assert.InRange(result, 0, 100);
        }

        [Fact]
        public async Task MultipleJobs_ShouldAllComplete()
        {
            var system = new ProcessingSystem(workerCount: 2, maxQueueSize: 10);

            var jobs = Enumerable.Range(0, 5)
                .Select(_ => new Job
                {
                    Type = JobType.IO,
                    Payload = "delay:200",
                    Priority = 1
                })
                .ToList();

            var handles = jobs.Select(j => system.Submit(j)).ToList();

            var results = await Task.WhenAll(handles.Select(h => h.Result));

            Assert.Equal(5, results.Length);
        }
    }
}