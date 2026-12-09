# Контракты v1

Изменение полей согласуется с потребителями.

## События

Топик `sms.requests`, ключ сообщения = строковый `request_id`. Источник истины схемы:
`contracts/messages.py`, экспорт JSON Schema: `contracts/request.schema.json`.
Время с часовым поясом, UTC при сохранении; текст сохраняется без изменения кавычек.

```json
{"schema_version":1,"request_id":"8c27ca77-0c44-4e42-9ba9-95d657d9dcc1","text":"Meeting tomorrow","submitted_at":"2026-12-08T12:00:00Z"}
```

`sms.dead_letter`: schema_version, reason, source_topic, partition, offset.
Сырые сообщения в dead-letter и логах не сохраняются. Оригинал можно найти
по координатам в исходном топике до окончания retention.

## API

| Маршрут | Поведение |
| --- | --- |
| POST /v1/requests | text, заголовок Idempotency-Key UUID; 202 request_id/status=queued |
| GET /v1/requests/{id} | queued/completed/failed; текст, error_code; для completed prediction; feedback, если модератор уже сохранил метку |
| GET /v1/history | фильтры label/model_version/from/to, limit/offset; у строки те же поля, что у чтения одного запроса |
| POST /v1/requests/{id}/feedback | label=ham/spam, только после completed |
| GET /v1/analytics | `last_successful_etl`, `data_cutoff` и строки витрин; `from`/`to` фильтруют почасовые и качественные строки; снимок очереди остаётся последним срезом; пусто, если таблиц нет |
| GET /health/live, /health/ready | жизнь процесса / готовность зависимостей |
| GET /docs | OpenAPI |

Prediction: label, score, threshold, model_version; время и processing_ms в БД.
score — оценка класса spam, калибровка вероятностей не подтверждена.
Одинаковый Idempotency-Key и текст возвращают тот же ID, другой текст — 409.
Неверный ввод — 422, отсутствующий ID — 404. Статус queued — не готовый прогноз.

## БД и гарантии

`database/001_schema.sql` — стартовая схема. API атомарно вставляет requests и outbox.
Publisher подтверждает отправку Kafka перед отметкой published_at. Повтор допустим.
Если брокер недоступен, попытки продолжаются с паузой до 30 секунд. `max_attempts`
не удаляет событие и не оставляет принятый запрос без доставки: в лог пишется
`publish_over_threshold`, а следующая попытка всё равно выполняется.
Worker блокирует строку requests, вставляет prediction и обновляет status в одной
транзакции, после её завершения фиксирует offset. Повтор completed/failed не меняет результат.
API не должен менять text после создания. Новая повторная оценка — новый request_id.
В SQL CHECK используется length, в Python длина Unicode-строки: whitespace-only также
проверяется API через общую модель. DB CHECK не заменяет Python-валидацию.

Worker обрабатывает сообщения последовательно; один worker в первой поставке.
При DB/commit/DLQ-ошибке worker завершается без перехода к следующему сообщению;
Compose перезапускает процесс и сообщение читается с подтверждённого offset.
Невалидная схема, неизвестный ID и несовпадение текста уходят в DLQ без изменения
исходной заявки. Терминальный failed ставит только владелец подтверждённого запроса.

`processing_ms` — модель и DB connection до записи; histogram worker включает DB commit
и Kafka commit. End-to-end измеряется отдельно от submitted_at до predicted_at.
Не называть эти разные интервалы одним latency.
