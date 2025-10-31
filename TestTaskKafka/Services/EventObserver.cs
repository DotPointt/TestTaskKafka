using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;


namespace TestTaskKafka.Services;

// DTO для сериализации результата
public class UserEventCount
{
    [JsonPropertyName("userId")]
    public int UserId { get; set; }

    [JsonPropertyName("eventType")]
    public string EventType { get; set; } = string.Empty;

    [JsonPropertyName("count")]
    public int Count { get; set; }
}

public class EventObserver : IObserver<string>
{
    private readonly string _name;
    private readonly string[]? _allowedEventTypes;
    private readonly ConcurrentDictionary<(int UserId, string EventType), int> _userEventCounts;
    private readonly string _outputFilePath;
    private readonly object _lock = new();

    public EventObserver(
        string name = "Observer",
        string[]? allowedEventTypes = null,
        string outputFilePath = "event_counts.json")
    {
        _name = name;
        _allowedEventTypes = allowedEventTypes;
        _userEventCounts = new ConcurrentDictionary<(int, string), int>();
        _outputFilePath = outputFilePath;
    }

    public void OnNext(string value)
    {
        try
        {
            Console.WriteLine($"[{_name}] Получено сообщение: {value}");

            using var doc = JsonDocument.Parse(value);
            var root = doc.RootElement;

            if (!root.TryGetProperty("userId", out var userIdElem) ||
                !root.TryGetProperty("eventType", out var eventTypeElem))
            {
                Console.WriteLine($"[{_name}] Пропущено сообщение: отсутствуют userId или eventType");
                return;
            }

            if (!userIdElem.TryGetInt32(out int userId))
            {
                Console.WriteLine($"[{_name}] Пропущено сообщение: некорректный userId");
                return;
            }

            string eventType = eventTypeElem.GetString() ?? string.Empty;

            // Фильтрация по разрешённым типам событий (если заданы)
            if (_allowedEventTypes != null && !_allowedEventTypes.Contains(eventType))
            {
                Console.WriteLine($"[{_name}] Пропущено сообщение: eventType '{eventType}' не разрешён");
                return;
            }

            var key = (userId, eventType);
            _userEventCounts.AddOrUpdate(key, 1, (k, oldValue) => oldValue + 1);

            SaveToFile();
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[{_name}] Ошибка при обработке сообщения: {ex.Message}");
        }
    }

    public void OnError(Exception error)
    {
        Console.WriteLine($"[{_name}] Ошибка: {error.Message}");
    }

    public void OnCompleted()
    {
        Console.WriteLine($"[{_name}] Поток завершён.");
        SaveToFile();
    }

    private void SaveToFile()
    {
        lock (_lock)
        {
            try
            {
                // Преобразуем словарь в список объектов UserEventCount
                var result = _userEventCounts
                    .Select(kvp => new UserEventCount
                    {
                        UserId = kvp.Key.UserId,
                        EventType = kvp.Key.EventType,
                        Count = kvp.Value
                    })
                    .ToList();

                var options = new JsonSerializerOptions { WriteIndented = true };
                string json = JsonSerializer.Serialize(result, options);
                File.WriteAllText(_outputFilePath, json);
                Console.WriteLine($"[{_name}] Данные сохранены в {_outputFilePath}");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[{_name}] Ошибка при сохранении в файл: {ex.Message}");
            }
        }
    }
}