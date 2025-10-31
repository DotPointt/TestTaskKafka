using System.Reactive.Subjects;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TestTaskKafka.Services;


var builder = Host.CreateApplicationBuilder(args);
builder.Logging.AddConsole();


builder.Services.AddSingleton<EventObservable>();
builder.Services.AddSingleton<IObserver<string>, EventObserver>();
builder.Services.AddHostedService<KafkaConsumerService>();

var host = builder.Build();

var observable = host.Services.GetRequiredService<EventObservable>();
var observer = host.Services.GetRequiredService<IObserver<string>>();
observable.Subscribe(observer);

await host.RunAsync();







        // Subject<int> sub = new Subject<int>();
        //
        // public static EventObservable observable = new EventObservable();
        //
        // static void Main(string[] args)
        // {
        //     
        //     
        //     // sub.OnNext(111); 
        //     //
        //     // sub.Subscribe(Console.WriteLine); 
        //     //
        //     // sub.OnNext(234); 
        //     //
        //     // sub.OnNext(234); 
        //     // sub.OnNext(234);
        // }
        
        
        