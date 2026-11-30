# Сервер доставки окружений

`sync-engine` принимает manifest v1 от `sqlrs-manifest`, сохраняет проверенные объекты в пользовательском кэше и публикует рабочее дерево в `<data>/environments/<env_id>/`. Клиент задаёт файлы и полные листинги, необходимые сценарию. После ответа о готовности runner может использовать этот каталог как рабочий.

## Запуск

Команды сборки выполняются из каталога `sync-engine`.

```sh
go build -buildvcs=false -o /tmp/sync-engine ./cmd/sync-engine
go build -buildvcs=false -o /tmp/sqlrs-manifest ./cmd/sqlrs-manifest
```

Задайте одинаковое значение `SQLRS_TOKEN` в терминалах сервера и клиента. Для данных выделите отдельный каталог с доступом на запись только у владельца стенда. Его подкаталоги `staging/`, `actors/` и `environments/` должны находиться на одной файловой системе для атомарной записи объектов и публикации окружений.

```sh
/tmp/sync-engine -data "$HOME/.local/share/sync-engine" -listen 127.0.0.1:8080
```

## Пример доставки и запуска SQL

В терминале клиента подготовьте SQL-файл и список зависимостей.

```sh
sample=$(mktemp -d)
mkdir -p "$sample/input/db"
printf '%s\n' 'SELECT 42;' > "$sample/input/db/query.sql"
printf '%s\n' '{"complete_dirs":["db"]}' > "$sample/required.json"
/tmp/sqlrs-manifest --server http://127.0.0.1:8080 \
  --root "$sample/input" --required "$sample/required.json"
```

Клиент напечатает `manifest_id` и `env_id`. На машине сервера подставьте полученный `env_id` в команду. При установленном SQLite результатом будет `42`.

```sh
sqlite3 :memory: < "$HOME/.local/share/sync-engine/environments/<env_id>/db/query.sql"
```
