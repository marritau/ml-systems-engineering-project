# SMS Spam Review

Сервис предварительной фильтрации англоязычных SMS для модератора.
Подозрительные сообщения отмечаются для проверки, автоматического удаления нет.
Польза — приоритизация ручного просмотра; снижение затрат в реальном бизнесе ещё не измерялось.

## Текущее состояние

Готовы данные и модель, worker, API, publisher, Airflow и аналитические витрины.
UI и Grafana ещё не собраны. Это не завершённый финальный проект.

```mermaid
flowchart LR
 UI[Streamlit: роль 4] --> API[API: роль 2]
 API --> DB[(PostgreSQL)]
 DB --> P[Outbox publisher: роль 2]
 P --> K[Kafka sms.requests]
 K --> W[ML worker: готов]
 W --> DB
 ETL[Airflow refresh_analytics] --> DB
 DB --> G[Grafana: роль 4]
```

## Где работать

Сначала прочитайте [распределение команды](docs/TEAM.md), затем
[контракты v1](docs/CONTRACTS.md). [Данные и методология](docs/DATA.md).
[Выбор UCI или Super SMS и внешняя проверка IMC](docs/DATASETS.md).
Основная модель проверена отдельно на независимых сообщениях IMC: Recall 59.43%
против 95.31% на исходном test UCI. Это ограничение переносимости, а не доказательство
качества на современном потоке. Отдельный Super SMS-кандидат повышает обнаружение
на общем holdout, но превышает ориентир ложных срабатываний; default не изменён.
Измеренные результаты и split hashes: [evaluation.json](reports/evaluation.json).
Модель и её версия: [manifest.json](models/manifest.json).
Выполненные и ожидающие проверки: [VALIDATION.md](docs/VALIDATION.md).

| Путь | Содержимое |
| --- | --- |
| training/ | скачивание, аудит, split, сравнение, выбор порога, экспорт |
| ml/ | общий загрузчик и инференс Pipeline |
| models/ | начальная модель для запуска без обучения |
| services/worker/ | Kafka consumer, DB commit перед offset commit, Dockerfile |
| contracts/ | проверка события и JSON Schema |
| database/ | схема PostgreSQL, включая витрины |
| dags/ | DAG Airflow: проверки и пересчёт витрин каждые 5 минут |
| analytics/ | формулы и запуск одного среза |
| airflow/ | образ scheduler/webserver |
| tests/ | проверки модели, контрактов и порядка обработки |
| sample_data/ | синтетические примеры для будущего UI |
| docs/ | инструкции участников и ограничения |

## Локальные проверки

Python 3.12:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
docker compose config -q
```

Обучение не требуется для инференса. Для воспроизведения эксперимента:
`python -m training.train`. Окружение должно соответствовать requirements.txt.

## Docker

```powershell
docker compose up -d --build
docker compose ps
docker compose logs --tail 50 worker
docker compose logs --tail 50 airflow-scheduler
```

Демонстрационные credentials PostgreSQL: sms/sms_local_password, база sms.
Из контейнеров: postgres:5432, kafka:9092. С компьютера: localhost:5433 и localhost:9094.
Worker metrics: http://localhost:8001/metrics . API: http://localhost:8000/docs .
Airflow: http://localhost:8080 (`admin` / `admin`). Первый запуск дольше: скачивается образ
и создаётся служебная база `airflow`. DAG `refresh_analytics` не на паузе и идёт каждые 5 минут.
Формулы, пороги пустых знаменателей и проверка повтора без дублей: [docs/ANALYTICS.md](docs/ANALYTICS.md).
Для изменения локальных настроек используйте .env.example как образец .env.
Изменение credentials не меняет уже созданную PostgreSQL volume.

Остановка с сохранением данных: `docker compose down`.
`docker compose down -v` удаляет данные этого проекта; использовать только для явного сброса.
Образы и volumes других проектов не удалять.

## Проверки и ограничения

Проверены Linux Docker build, работа с живыми Kafka/PostgreSQL, пакет из 100 сообщений,
повторная доставка, dead-letter и восстановление после остановки worker/брокера/БД.
Команды воспроизведения и границы проверок приведены в docs/VALIDATION.md.
Один брокер и локальные volumes не являются высокодоступным production-кластером.
Пустая очередь не доказывает правильность модели; качество описано отдельно в DATA.md.
Источник данных: UCI SMS Spam Collection, Almeida и Hidalgo, CC BY 4.0, DOI 10.24432/C5CC84.
