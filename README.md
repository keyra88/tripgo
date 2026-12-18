# TripGo — Trip Service

## 1. Инструкция по запуску

Для локального запуска нужны Go 1.27.1 или новее, `make` и `tripgoctl`.
Для `make generate` нужен `protoc`. Для `make lint` нужен `golangci-lint` v2, собранный с поддержкой Go 1.27.

### 1.1. Локальный запуск через `tripgoctl` и `make`

```bash
# 1. Запуск PostgreSQL, Redpanda, телеметрии и заглушки Push Service
tripgoctl cluster start           # один раз на машине
tripgoctl environment start
tripgoctl connect

# 2. Применение миграций базы данных
make migrate

# 3. Запуск сервиса
make run
```

Сервис читает адреса зависимостей из сгенерированного `.env`. По умолчанию
HTTP слушает `:8080`, gRPC слушает `:9091`. Версия окружения задана в `environment.toml`.

### 1.2. Запуск в Docker

Сервис собирается с помощью многостадийного Dockerfile на базе `gcr.io/distroless/static-debian12:nonroot`:

```bash
# Сборка образа
docker build -f deploy/Dockerfile -t tripgo-service:local .

# В .env.docker укажите адреса зависимостей, доступные из контейнера.
# На Docker Desktop для сервисов на хосте используйте host.docker.internal.
docker run -d --name tripgo-app \
  -p 8080:8080 -p 9091:9091 \
  --env-file .env.docker \
  tripgo-service:local
```

---

## 2. Переменные окружения

| Переменная | Описание | Значение по умолчанию / Пример |
|---|---|---|
| `LOG_LEVEL` | Минимальный уровень логов | `info` |
| `HTTP_ADDR` | Сетевой адрес и порт HTTP-сервера | `:8080` |
| `GRPC_ADDR` | Сетевой адрес и порт gRPC-сервера | `:9091` |
| `WATCH_POSITIONS_BUFFER_SIZE` | Максимум ожидающих координат на подписчика | `16` |
| `WATCH_POSITIONS_DRAIN_TIMEOUT` | Время на отправку оставшихся координат после завершения поездки | `1s` |
| `PUSH_GRPC_ADDR` | Адрес gRPC заглушки Push Service в формате `host:port` | Обязательная, из `.env` |
| `BROKER_BROKERS` | Адреса Kafka в формате `host:port` через запятую | Обязательная, из `.env` |
| `BROKER_REQUEST_TIMEOUT` | Таймаут публикации, коммита оффсета и сбора лага | `2s` |
| `TRIP_EVENTS_TOPIC` | Топик событий | `trip.events.v1` |
| `TRIP_COMMANDS_TOPIC` | Топик команд | `trip.commands.v1` |
| `TRIP_COMMANDS_DLQ_TOPIC` | Топик DLQ | `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | Группа потребителя команд | `trip-service` |
| `CONSUMER_WORKERS` | Максимум записей за чтение и верхняя граница числа параллельно обрабатываемых партиций | `4` |
| `SHUTDOWN_TIMEOUT` | Общий бюджет времени на полную остановку сервиса (Graceful Shutdown) | `10s` |
| `HTTP_READ_TIMEOUT` | Таймаут чтения запроса HTTP-сервером | `5s` |
| `HTTP_READ_HEADER_TIMEOUT` | Таймаут чтения заголовков HTTP-сервером | `2s` |
| `HTTP_WRITE_TIMEOUT` | Таймаут записи ответа HTTP-сервером | `10s` |
| `HTTP_IDLE_TIMEOUT` | Таймаут ожидания в режиме keep-alive | `120s` |
| `DATABASE_URL` | Строка подключения к PostgreSQL | Обязательная, из `.env` |
| `DATABASE_MAX_CONNS` | Максимальное количество соединений в пуле | `10` |
| `DATABASE_MIN_CONNS` | Минимальное количество поддерживаемых соединений в пуле | `2` |
| `DATABASE_MAX_CONN_LIFETIME` | Максимальное время жизни соединения | `30m` |
| `DATABASE_CONNECT_TIMEOUT` | Таймаут на установку соединения с БД | `5s` |
| `DATABASE_QUERY_TIMEOUT` | Таймаут выполнения транзакций и одиночных запросов к БД | `3s` |
| `SERVICE_VERSION` | Версия сборки приложения для атрибута ресурса OTel (`service.version`) | `1.0.0` |
| `OTEL_SERVICE_NAME` | Имя сервиса для OpenTelemetry | `trip-service` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | HTTP-эндпоинт OTel Collector | Из `.env` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Протокол экспорта OTLP | `http/protobuf` |
| `OTEL_RESOURCE_ATTRIBUTES` | Дополнительные атрибуты ресурса OTel | `service.namespace=tripgo,deployment.environment=local` |
| `OTEL_TRACES_SAMPLER` | Стратегия сэмплирования трейсов | `parentbased_always_on` |

---

## 3. Принятые решения

### 3.1. Уровень изоляции транзакций: `Read Committed`

* **Почему выбран**:
  1. `Read Committed` является стандартным уровнем изоляции в PostgreSQL и обеспечивает оптимальный баланс между высокой производительностью под конкурентной нагрузкой и отсутствием «грязных» чтений.
  2. Защита от бизнес-конфликтов (запрет двух активных поездок у водителя) гарантируется на уровне СУБД с помощью уникального частичного индекса `trips_driver_id_active_idx`. Уровня `Read Committed` достаточно, так как уникальные индексы в PostgreSQL атомарно проверяются при вставке вне зависимости от уровня изоляции.
  3. Для завершения поездки используется атомарный `UPDATE trips SET status = 'completed' WHERE id = $1 AND status = 'active'` с предикатом статуса. В `Read Committed` PostgreSQL при обновлении строки берет эксклюзивную блокировку строки (`FOR UPDATE`), что исключает возможность гонки при параллельных вызовах `finish`.
  4. Более строгие уровни (`Repeatable Read`, `Serializable`) требуют механизма перезапуска транзакций (*retry*) при ошибках сериализации (`40001 serialization_failure`), что избыточно для текущей модели данных.

### 3.2. Менеджер транзакций (`TxManager`)

* **Интерфейс**:
  ```go
  type TxManager interface {
      Do(ctx context.Context, fn func(ctx context.Context) error) error
  }
  ```
* **Реализация**:
  - Контекстный подход: открытая транзакция `pgx.Tx` сохраняется в `context.Context` по закрытому ключу `txKey`.
  - Репозиторий прозрачно извлекает исполнителя (`txmanager.ExtractTx(ctx)`): если транзакция присутствует в контексте, запросы выполняются внутри нее; если нет — напрямую через пул `pgxpool.Pool`. Репозиторий не принимает транзакцию отдельным аргументом.
  - **Надёжный `Rollback` и `Commit`**: откат выполняется с контекстом `context.WithoutCancel(ctx)` и таймаутом `DATABASE_QUERY_TIMEOUT`, гарантируя освобождение ресурсов в СУБД даже при отмене клиентского запроса. Коммит выполняется строго в контексте запроса (`context.WithTimeout(ctx, DATABASE_QUERY_TIMEOUT)`); если контекст запроса уже отменён, транзакция не коммитится, а откатывается.
  - **Поддержка вложенности**: при повторном вызове `Do` внутри уже существующей транзакции менеджер переиспользует текущую транзакцию, не открывая вторую.
  - Одиночные запросы вне транзакции (`GET /api/v1/trips/{tripId}` и `/ready`) также явно ограничены таймаутом `DATABASE_QUERY_TIMEOUT`.

### 3.3. Graceful Shutdown с жёстким лимитом общего бюджета

* Сервис слушает сигналы `SIGINT` и `SIGTERM`.
* Процедура завершения запускается в фоновой горутине:
  1. HTTP `Shutdown` и gRPC `GracefulStop` прекращают приём новых запросов и дожидаются текущих. gRPC health переходит в `NOT_SERVING`.
  2. Kafka consumer прекращает брать команды в работу. Уже начатые операции завершают обработку и коммит обработанного префикса. Сканер и воркеры позиций завершают работу после серверов.
  3. Закрываются клиенты Kafka и Push Service, телеметрия и пул БД. Истечение `SHUTDOWN_TIMEOUT` приводит к принудительному завершению с записью в лог.

### 3.4. Строгая валидация входящих тел запросов

* Для ручки создания поездки `POST /api/v1/trips` реализована строгая схема валидации JSON:
  - **Защита от мусора и лишних токенов**: проверяется отсутствие хвостовых данных (`{...} {}`).
  - **Регистрозависимость и `additionalProperties: false`**: допускаются строго поля `"user_id"`, `"driver_id"`, `"start_point"`, `"end_point"`, `"price"`. Поля с некорректным регистром (например, `"PrIcE"`) или неизвестные ключи отклоняются с ошибкой `400 invalid_request`.
  - **Проверка обязательности и запрет `null`**: пропуск любого из полей или передача `null` возвращает `400 invalid_request`. Допустимый ноль (`price: 0`) корректно принимается как валидная неотрицательная цена.
  - **Валидация координат**: поля `latitude` и `longitude` проверяются на диапазоны WGS 84 (`[-90, 90]` и `[-180, 180]`).

### 3.5. Сквозная наблюдаемость при паниках и стандартизация Problem Details

* Сервис использует кастомный middleware `middleware.Recoverer`, который перехватывает необработанные паники, логирует стектрейс и возвращает клиенту ответ `500 Internal Server Error` с заголовком `Content-Type: application/problem+json` и кодом `"internal_error"` в строгом соответствии с контрактом OpenAPI.
* **Сохранение контекста телеметрии**: `Recoverer` передает контекст со спаном через context-holder, благодаря чему в логе `"panic recovered"` всегда присутствуют актуальные `trace_id` и `span_id`.
* **Сквозная обработка в цепочке middleware**: `Logging` через `defer` пишет обязательную запись `"request handled"` со статусом `500` и уровнем `ERROR`, `Tracing` помечает спан статусом `codes.Error` с атрибутом `error.type: "panic"`, а `Metrics` фиксирует запрос в гистограмме длительности перед передачей управления в `Recoverer`.

### 3.6. Запрет двух активных поездок на одного водителя

* На уровне схемы данных создан частичный уникальный индекс:
  ```sql
  CREATE UNIQUE INDEX trips_driver_id_active_idx ON trips (driver_id) WHERE status = 'active';
  ```
* При попытке одновременного или повторного создания поездки для водителя с уже активной поездкой PostgreSQL возвращает ошибку `23505` (`unique_violation`).
* Репозиторий перехватывает код ошибки `23505` и трансформирует ее в доменную ошибку `domain.ErrDriverBusy`, которая преобразуется хендлером в ответ `409 Conflict` со структурой RFC 9457 (`code: driver_busy`).

### 3.7. Идемпотентность `POST /api/v1/trips` по `Idempotency-Key` (задание со звёздочкой)

* **Хранение**: таблица `idempotency_keys` с временем жизни `expires_at = now() + 24h`.
* **Хеширование запроса с полной точностью**: вычисляется SHA-256 хеш канонического представления входных параметров. Для координат используется `strconv.FormatFloat(val, 'g', -1, 64)`, что исключает округление и обеспечивает сохранение микроразличий в координатах (разница даже в 7-м знаке возвращает `409 idempotency_conflict`).
* **Повторное использование истекшего ключа (TTL 24h)**: метод сохранения использует `INSERT ... ON CONFLICT (key) DO UPDATE`, поэтому при повторном использовании ключа спустя 24 часа запись атомарно перезаписывается для новой поездки без ошибки уникальности первичного ключа (`500`).
* **Защита от состояния гонки при одинаковом ключе**: транзакционный рекомендательный замок PostgreSQL `pg_advisory_xact_lock(hashtext(key))` сериализует конкурентные запросы с одним ключом.

### 3.8. Многостадийный Dockerfile (задание со звёздочкой)

* Многостадийная сборка:
  - Слой сборщика: `golang:alpine`, компиляция статического бинарника без зависимостей (`CGO_ENABLED=0`, `-trimpath`, `-ldflags="-s -w"`).
  - Финальный образ: `gcr.io/distroless/static-debian12:nonroot`.
* Безопасность: процесс запускается от непривилегированного пользователя `nonroot:nonroot` (UID 65532).
* Чистота образа: `.dockerignore` исключает `.git`, тесты, документацию и локальные `.env` файлы.
* Размер итогового образа: **~33 MB** (content size ~7.7 MB).

### 3.9. Группировка метрик активных запросов

* В функции `GetRoutePattern` реализовано сопоставление маршрута до вызова хендлера через `rctx.Routes.Find(chi.NewRouteContext(), r.Method, r.URL.Path)`.
* Это гарантирует, что метрика `http.server.active_requests` и корневой спан `Tracing` оперируют шаблоном маршрута (`/api/v1/trips/{tripId}`) даже для запросов с разными динамическими UUID, предотвращая взрыв кардинальности.

---

## 4. Опрос устаревших поездок

```text
PostgreSQL → сканер по тикеру → ограниченная FIFO-очередь → воркеры → Push Service
```

`POST /api/v1/trips/{tripId}/positions` сохраняет точку и обновляет
`trips.last_position_at` в одной транзакции. PostgreSQL берёт максимум из
предыдущего значения и `recorded_at`. Ожидающий запрос координат отменяется
после успешного сохранения точки или завершения поездки. `GET /api/v1/trips/{tripId}/positions` возвращает весь
маршрут, отсортированный по `recorded_at`, затем по `id`.

Каждый тик сканер одним запросом выбирает активные поездки. Возраст считается
от `COALESCE(last_position_at, started_at)`. Частичный покрывающий индекс
`trips_active_position_at_idx` поддерживает фильтрацию и порядок от самых
старых поездок. Воркеры отправляют `REQUEST_POSITION` на `driver_id` с
`trip_id` в `data`. Пока задача ждёт или выполняется, повторная постановка
пропускается. Отменённая задача остаётся в канале до чтения воркером.

Если очередь заполнена, сканер регистрирует `result=dropped`, пишет `Warn`
и продолжает обход. На следующем тике PostgreSQL снова вернёт поездку, если
она всё ещё активна и у неё нет свежих координат. Для вызова Push Service
воркер делает одну попытку. После её завершения действует пауза
`POSITION_CHECK_INTERVAL` для этой поездки, даже если между тиками изменилось
время ожидания в очереди. До конца паузы сканер учитывает поездку как
`result=duplicate`. Время окончания паузы хранится в памяти пула, истёкшие
отметки удаляются на тиках. После рестарта опрос возобновляется по данным
PostgreSQL.

| Переменная | Назначение | Значение по умолчанию |
|---|---|---|
| `POSITION_CHECK_INTERVAL` | Период сканирования и пауза между запросами по одной поездке | `30s` |
| `POSITION_STALE_AFTER` | Возраст координаты или поездки без точек для опроса | `60s` |
| `POSITION_WORKERS` | Число воркеров | `4` |
| `POSITION_QUEUE_SIZE` | Ёмкость канала | `100` |
| `PUSH_REQUEST_TIMEOUT` | Бюджет одного запроса к Push Service | `1s` |
| `PUSH_ADMIN_URL` | Адрес для настройки заглушки при ручной проверке | Из `.env` |
| `SHUTDOWN_TIMEOUT` | Общий бюджет остановки сервиса | `10s` |

Логи запросов видны через `tripgoctl environment logs push-service`. В Grafana
можно проверить заполненность очереди, число занятых воркеров и рост
`tripgo.stale_checks{result="dropped"}` под нагрузкой. Спан обработки задачи
содержит ссылку на спан сканирования и дочерний спан gRPC-вызова Push Service.

---

## 5. Команды Makefile

Для интеграционных тестов используйте отдельную PostgreSQL-базу. Сначала
выполните `make migrate` на этой базе. Тесты очищают таблицы через `TRUNCATE`.

* `make generate` — кодогенерация роутера OpenAPI (`oapi-codegen`) и моков (`mockgen` через `go:generate`).
* `make migrate` — накат всех миграций базы данных (`goose up`).
* `make migrate-down` — откат последней миграции базы данных (`goose down`).
* `make run` — компиляция и запуск сервиса локально.
* `make test` — запуск модульных и интеграционных тестов с детектором гонок и расчётом покрытия пакетов `domain` и `usecase`. Для модульных тестов без PostgreSQL используйте `go test -race ./...`.
* `make test-integration` — запуск интеграционных тестов с реальной СУБД PostgreSQL. Каждый тест изолирован и автоматически очищает свои данные через `cleanDB` (`TRUNCATE TABLE ... CASCADE`), что гарантирует воспроизводимость и независимость тестов при повторных запусках (`-count=2`).
* `make lint` — запуск полного набора линтеров (`golangci-lint`) со строгой проверкой архитектурных слоёв через `depguard`.
* `make docker-build` — сборка компактного Docker-образа сервиса (`deploy/Dockerfile`).

---

## 6. Архитектура сервиса

Сервис построен по принципам чистой архитектуры (Clean Architecture / Ports & Adapters). Кодовая база разделена на независимые слои с направлением зависимостей строго **снаружи внутрь**.

```
                              ┌────────────────────────┐
                              │    cmd/trip-service    │  (Composition Root / main)
                              └───────────┬────────────┘
                                          │
                   ┌──────────────────────┴──────────────────────┐
                   ▼                                             ▼
       ┌────────────────────────┐                   ┌────────────────────────┐
       │     internal/http      │                   │  internal/repository   │
       │  (Транспортный слой)   │                   │  (Инфраструктура БД)   │
       └───────────┬────────────┘                   └────────────┬───────────┘
                   │                                             │
                   │  зависит от интерфейсов usecase             │  реализует интерфейсы
                   ▼                                             │  репозиториев
       ┌────────────────────────┐                                │
       │    internal/usecase    │◄───────────────────────────────┘
       │ (Бизнес-сценарии /     │
       │   порты-контракты)     │
       └───────────┬────────────┘
                   │
                   │  чистая бизнес-логика
                   ▼
       ┌────────────────────────┐
       │    internal/domain     │  (Сущности, методы перехода состояний,
       │   (Ядро приложения)    │   доменные ошибки и валидация)
       └────────────────────────┘
```

### 6.1. Назначение слоёв

| Слой | Путь пакета | Назначение и ответственность |
|---|---|---|
| **Domain** | `internal/domain/trip` | Ядро бизнес-логики: сущность `Trip`, правила переходов состояний (`Trip.Finish(at time.Time)`), валидация полей модели (`Trip.Validate()`), доменные ошибки (`ErrTripNotFound`, `ErrTripCompleted`, `ErrDriverBusy`, `ErrInvalidRequest`, `ErrIdempotencyConflict`) и тип ошибки валидации `ValidationError`. Не зависит ни от каких библиотек, фреймворков и инфраструктуры. |
| **Model** | `internal/model` | Межуровневые типы и структуры данных (`Trip`, `Point`, `Status`, `IdempotencyRecord`), позволяющие слоям обмениваться сущностями без циклических импортов. |
| **Usecase** | `internal/usecase/trip/{create,get,finish,addposition,listpositions}` | Сценарии использования приложения. Координируют выполнение бизнес-логики: вызывают методы домена, управляют транзакциями через `TxManager`, сохраняют/читают данные через интерфейсы репозиториев, регистрируют бизнес-метрики. |
| **Transport** | `internal/http/trip/{create,get,finish,addposition,listpositions}` | HTTP-адаптеры: строгая десериализация и валидация JSON-запросов, вызов соответствующего usecase, сериализация ответа. `internal/http/trip/handler.go` объединяет адаптеры в реализацию интерфейса `api.ServerInterface`. Логирование доменных и валидационных ошибок через контекстный `*slog.Logger` с сохранением `trace_id`. |
| **Error Mapping** | `internal/http/domainerror` | Единая точка трансляции доменных ошибок в структуру RFC 9457 `application/problem+json`. Скрывает внутренние детали инфраструктуры (при 500 никогда не возвращает SQL-ошибки или стектрейсы клиенту). |
| **Middleware** | `internal/http/middleware` | Фиксированная цепочка промежуточной обработки: `Recover -> Tracing -> Logging -> Metrics -> router`. Обеспечивает pre-routing сопоставление маршрутов для устранения High Cardinality, корреляцию логов и трейсов (`trace_id`, `span_id`) и сквозную обработку паник. |
| **Repository** | `internal/repository/trip` | Адаптер к базе данных PostgreSQL. Реализует интерфейсы, требуемые usecase, с использованием SQL-билдера `squirrel` и пула `pgxpool.Pool`. |
| **Background polling** | `internal/worker/positions`, `internal/gateway/push` | Сканирование поездок, обработка ограниченной очереди и gRPC-адаптер к Push Service. |
| **Infrastructure** | `internal/infra/{postgres,telemetry,kafka}` | Инфраструктурные компоненты: подключение к PostgreSQL с `otelpgx`, контекстный менеджер транзакций `txmanager.TxManager`, OpenTelemetry SDK (TracerProvider, MeterProvider, OTLP HTTP-экспортеры, контекстный handler для `log/slog`). |
| **Container** | `internal/container` | Composition Root: явное связывание всех зависимостей сервиса в коде без глобальных переменных, скрытых синглтонов или сторонних DI-библиотек. |
| **App Entrypoint**| `cmd/trip-service` | Точка входа в приложение: загрузка конфигурации, сборка контейнера, запуск HTTP, gRPC и потребителя Kafka, координация Graceful Shutdown по тайм-бюджету. |

### 6.2. Правила зависимостей и контроль через `depguard`

Зависимости направлены исключительно внутрь. Направление импортов контролируется линтером `depguard` в `.golangci.yml`:
1. `internal/domain`: **запрещено** импортировать `net/http`, `chi`, `pgx`, `squirrel`, `otel`, `api`.
2. `internal/usecase`: **запрещено** импортировать `net/http`, `chi`, `pgx`, `squirrel`, `api`.
3. `internal/http/*`: **запрещено** импортировать `internal/repository/*` и `internal/infra/*`.

### 6.3. Расположение интерфейсов

Интерфейсы объявляются на стороне **потребителя** (внутри пакета, которому требуется зависимость), а не на стороне реализации:
- `internal/usecase/trip/create/contract.go`: интерфейсы `TripRepository` и `TxManager`.
- `internal/usecase/trip/finish/contract.go`: интерфейсы `TripRepository` и `TxManager`.
- `internal/usecase/trip/get/contract.go`: интерфейс `TripRepository`.
- `internal/http/trip/{create,get,finish,addposition,listpositions}/contract.go`: интерфейсы соответствующих сценариев использования.
- `internal/http/trip/handler.go`: узкий интерфейс `Pinger` (`Ping(ctx context.Context) error`).

**Почему интерфейсы объявлены у потребителя:**
1. **Принцип инверсии зависимостей (DIP)**: высокоуровневые модули (usecase) не должны зависеть от низкоуровневых модулей (репозиторий PostgreSQL). Оба должны зависеть от абстракций.
2. **Минимализм и изоляция (ISP)**: каждый юзкейс определяет ровно те методы, которые необходимы для его выполнения. Например, для сценария `get` требуется только `GetTripByID`, поэтому мок в тестах тривиален и не требует реализации методов создания или блокировок.
3. **Расширяемость**. Адаптеры HTTP, gRPC и Kafka вызывают общие сценарии поездок. Контракты protobuf, JSON и Kafka остаются в адаптерах.


## 7. gRPC

Сервис `tripgo.trip.v1.TripService` работает над теми же сценариями, что и HTTP.
Контракты Trip и Push генерируются командой `make generate`, только protobuf можно
перегенерировать через `make generate-proto`. Включены gRPC health и reflection.

| RPC | Операция |
|---|---|
| `CreateTrip` | Создать поездку. Принимает необязательный UUID `idempotency_key` с тем же поведением, что у HTTP `Idempotency-Key`. |
| `GetTrip` | Прочитать поездку по UUID. |
| `FinishTrip` | Завершить активную поездку и попытаться опубликовать событие после коммита. |
| `AddPosition` | Сохранить координату активной поездки. |
| `ListPositions` | Прочитать маршрут в порядке `recorded_at, id`. Опциональные `from` и `to` включают границы, `limit=0` возвращает все подходящие точки. |
| `WatchTripPositions` | Подписаться на новые координаты активной поездки. Поток закрывается после её завершения. |

| Ошибка | Код gRPC |
|---|---|
| Некорректный запрос или доменная валидация | `INVALID_ARGUMENT` |
| Поездка отсутствует | `NOT_FOUND` |
| Поездка завершена | `FAILED_PRECONDITION` |
| Водитель занят или ключ идемпотентности занят другим запросом | `ALREADY_EXISTS` |
| Буфер подписки переполнен или не опустел в пределах таймаута завершения | `RESOURCE_EXHAUSTED` |
| Сервис закрывает подписки перед остановкой | `UNAVAILABLE` |
| Внутренняя ошибка | `INTERNAL` |

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"service":"tripgo.trip.v1.TripService"}' \
  localhost:9091 grpc.health.v1.Health/Check
```

Подписчики `WatchTripPositions` получают координаты, сохранённые через HTTP и
gRPC после открытия подписки. Историю маршрута можно получить через
`ListPositions`. Для каждого подписчика выделяется отдельный буфер. При
переполнении поток завершается с `RESOURCE_EXHAUSTED`. При остановке сервиса
поток закрывается с `UNAVAILABLE` до ожидания `GracefulStop`. Подписка и запись
координат должны обслуживаться одним экземпляром Trip Service.

Адаптер Push использует gRPC `SendPush` на `PUSH_GRPC_ADDR`. Сервис создаёт одно
соединение и закрывает его при остановке. Каждый вызов имеет таймаут
`PUSH_REQUEST_TIMEOUT`. `UNAVAILABLE`, `DEADLINE_EXCEEDED` и `RESOURCE_EXHAUSTED`
видны по коду ошибки в логе воркера и в `rpc.client.duration{rpc.grpc.status_code}`.

## 8. Kafka

Курс создаёт три топика. Таблица описывает их конфигурацию по умолчанию.
Форматы JSON и примеры находятся в [контрактах событий](contracts/events/README.md).

| Топик | Сообщение | Ключ | Заголовки |
|---|---|---|---|
| `trip.events.v1` | `TripCompletedEvent` | `trip_id` | `event_type=trip.completed`, `event_id`, `content-type=application/json` |
| `trip.commands.v1` | `CreateTripCommand` | `driver_id` | `content-type=application/json` |
| `trip.commands.v1.dlq` | Исходное сообщение | Исходный ключ | `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

Входящие команды обрабатывает группа `trip-service`. Перед созданием поездки
`INSERT … ON CONFLICT DO NOTHING` занимает `command_id` в `processed_commands`.
Вставка, создание поездки и запись статуса коммитятся одной транзакцией.
Дубликат завершает обработку с `result=duplicate`. При ошибке транзакция
откатывается, сообщение пересылается в DLQ с исходным ключом и телом.
Оффсет продвигается только по обработанному префиксу партиции после коммита БД,
обнаружения дубликата или подтверждения DLQ брокером. После сбоя DLQ или коммита
исходный оффсет остаётся доступен для повторной доставки. Повторные попытки
применить бизнес-команду перед DLQ в лабораторной работе 4 отсутствуют.

Событие публикуется после коммита завершения поездки. Если процесс остановится
между коммитом PostgreSQL и отправкой или если Kafka отклонит запись, поездка
останется завершённой, а событие может потеряться. При таймауте исход записи
может быть неизвестен. HTTP возвращает `200` при успешном завершении поездки.
Ошибка публикации видна в логе `Error` и
`tripgo.events.published{event_type="trip.completed",result="error"}`.
Transactional outbox предусмотрен вариантом A лабораторной работы 5.

Трассировка идёт через W3C TraceContext в gRPC metadata и заголовках Kafka.
Метрики `rpc.server.duration`, `rpc.client.duration`, `messaging.publish.duration`,
`tripgo.events.published`, `tripgo.commands.consumed` и `tripgo.consumer.lag`
экспортируются через OpenTelemetry.
