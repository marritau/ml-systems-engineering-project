# Мониторинг

Prometheus забирает метрики API `:8000/metrics`, publisher `:8002/metrics` и worker `:8001/metrics` каждые 15 секунд.
Grafana поднимается вместе с Compose: http://localhost:3002, `admin` / `admin`.
Prometheus с компьютера: http://localhost:9095. Внутри Docker адрес prometheus:9090.
Дашборды лежат в папке SMS и подключаются сами.

| Дашборд | Что показывает |
| --- | --- |
| SMS operations | очередь, возраст backlog, свежесть ETL, доля помеченных spam, p95 worker, ошибки, журнал `etl_runs` |
| SMS quality | precision, recall и coverage по обратной связи, TP/FP/TN/FN, длина и URL-подобные тексты |

Пустая precision или recall на графике — нет знаменателя. Ноль туда не подставляется.
Доля flagged — это доля предсказаний `spam`, а не доля истинных спам-сообщений.
`latency` worker — время модели и записи. End-to-end от `submitted_at` до `predicted_at` считается отдельно в витрине `e2e_avg_ms` и в `scripts/measure_e2e.py`.

## Алерты

| Алерт | Условие | Зачем пауза |
| --- | --- | --- |
| Зависшая очередь SMS | `sms_backlog_oldest_age_seconds` больше 60 секунд | 30 секунд, чтобы обычный запрос короче 5 секунд не срабатывал |
| Устаревшие витрины SMS | успешный ETL старше 10 минут, либо его ещё не было (метрика равна 100000) | 10 минут, чтобы первый запуск Airflow не считался аварией |

Группа правил считается каждые 10 секунд: планировщик Grafana 11 принимает только интервал, кратный 10 секундам.

Проверка очереди: `docker compose stop worker`, отправить сообщение в UI, подождать около минуты, открыть Alerting. Вернуть worker: `docker compose start worker`.
Проверка витрин: `docker compose stop airflow-scheduler` и подождать дольше 10 минут после последнего успеха. Это специально медленная проверка, чтобы расписание в 5 минут не мигало.
На чистом старте витринный алерт может быть Pending. После первого успешного DAG он гаснет, если срез свежий.

`request_id` пишется в логи, не в labels Prometheus. Полный текст SMS в метрики и логи не пишется.

## Логи

| Сервис | Файл в контейнере | Ротация |
| --- | --- | --- |
| API | `/app/logs/api.log` | 2 МБ, 3 архива |
| publisher | `/app/logs/publisher.log` | 2 МБ, 3 архива |
| worker | `/app/logs/worker.log` | 2 МБ, 3 архива |
| Airflow | volume `airflow-logs` | служебные логи Airflow |

```bash
docker compose exec api tail -n 20 logs/api.log
docker compose exec publisher tail -n 20 logs/publisher.log
docker compose exec worker tail -n 20 logs/worker.log
```

События API: `accepted`, `replay`, `conflict`, `feedback`. По ним можно найти `request_id`.
Publisher пишет `published` только после подтверждения Kafka. Ошибка брокера не удаляет строку outbox: пауза растёт до 30 секунд, затем попытка повторяется.
