using System;
using System.Collections.Generic;
using System.Threading;

class Storage
{
    private readonly Queue<int> buffer = new Queue<int>();
    private readonly int capacity;

    private readonly Semaphore empty;
    private readonly Semaphore full;
    private readonly Semaphore mutex;

    public Storage(int capacity)
    {
        this.capacity = capacity;
        empty = new Semaphore(capacity, capacity);
        full = new Semaphore(0, capacity);
        mutex = new Semaphore(1, 1);
    }

    public void Put(int item, int producerId)
    {
        empty.WaitOne();
        mutex.WaitOne();

        try
        {
            buffer.Enqueue(item);
            Console.WriteLine($"Producer-{producerId} produced: {item} | buffer size = {buffer.Count}");
        }
        finally
        {
            mutex.Release();
            full.Release();
        }
    }

    public int Take(int consumerId)
    {
        full.WaitOne();
        mutex.WaitOne();

        try
        {
            int item = buffer.Dequeue();
            Console.WriteLine($"Consumer-{consumerId} consumed: {item} | buffer size = {buffer.Count}");
            return item;
        }
        finally
        {
            mutex.Release();
            empty.Release();
        }
    }
}

class Producer
{
    private readonly int id;
    private readonly Storage storage;
    private readonly int totalItems;
    private static int producedCounter = 0;
    private static readonly object lockObj = new object();

    public Producer(int id, Storage storage, int totalItems)
    {
        this.id = id;
        this.storage = storage;
        this.totalItems = totalItems;
    }

    public void Run()
    {
        while (true)
        {
            int item;
            lock (lockObj)
            {
                if (producedCounter >= totalItems)
                    break;

                producedCounter++;
                item = producedCounter;
            }

            storage.Put(item, id);
            Thread.Sleep(100);
        }

        Console.WriteLine($"Producer-{id} finished.");
    }
}

class Consumer
{
    private readonly int id;
    private readonly Storage storage;
    public const int PoisonPill = -1;

    public Consumer(int id, Storage storage)
    {
        this.id = id;
        this.storage = storage;
    }

    public void Run()
    {
        while (true)
        {
            int item = storage.Take(id);
            if (item == PoisonPill)
                break;

            Thread.Sleep(150);
        }

        Console.WriteLine($"Consumer-{id} finished.");
    }
}

class Program
{
    static void Main()
    {
        Console.Write("Введіть обсяг пам'яті: ");
        int capacity = int.Parse(Console.ReadLine());

        Console.Write("Введіть загальну кількість товарів: ");
        int totalItems = int.Parse(Console.ReadLine());

        Console.Write("Введіть кількість виробників: ");
        int producerCount = int.Parse(Console.ReadLine());

        Console.Write("Введіть кількість споживачів: ");
        int consumerCount = int.Parse(Console.ReadLine());

        Storage storage = new Storage(capacity);

        Thread[] producers = new Thread[producerCount];
        Thread[] consumers = new Thread[consumerCount];

        for (int i = 0; i < consumerCount; i++)
        {
            Consumer consumer = new Consumer(i + 1, storage);
            consumers[i] = new Thread(consumer.Run);
            consumers[i].Start();
        }

        for (int i = 0; i < producerCount; i++)
        {
            Producer producer = new Producer(i + 1, storage, totalItems);
            producers[i] = new Thread(producer.Run);
            producers[i].Start();
        }

        foreach (Thread producer in producers)
            producer.Join();

        for (int i = 0; i < consumerCount; i++)
            storage.Put(Consumer.PoisonPill, 0);

        foreach (Thread consumer in consumers)
            consumer.Join();

        Console.WriteLine("Program finished successfully.");
    }
}
