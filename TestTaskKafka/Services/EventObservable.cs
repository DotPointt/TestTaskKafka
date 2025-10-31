using System.Reactive.Disposables;

namespace TestTaskKafka.Services;

public class EventObservable : IObservable<string>
{
    private List<IObserver<string>> _observers = new();
    
    public IDisposable Subscribe(IObserver<string> observer)
    {
        if (observer == null)
            throw new ArgumentNullException(nameof(observer));
        
        lock (_observers)
        {
            _observers.Add(observer);
        }
        
        return Disposable.Empty;
    }
    
    public void Notify(string message)
    {
        IObserver<string>[] currentObservers;
        lock (_observers)
        {
            currentObservers = _observers.ToArray();
        }

        foreach (var observer in currentObservers)
        {
            observer.OnNext(message);
        }
    }
}