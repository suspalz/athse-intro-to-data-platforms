#!/bin/bash
# HW6: загрузка и аналитика данных в Apache Cloudberry через gpfdist (team-17, gvtimofeev)
# Скрипт воспроизводит шаги 1-8 из INSTRUCTION.md на общем учебном кластере Apache Cloudberry 2.2.0:
# копирует taxi_small.csv в /srv/gpfdist/team17/taxi_small_gvtimofeev.csv, грузит 100 000 строк
# через gpfdist и EXTERNAL TABLE в распределенную таблицу team17.team17_gvtimofeev_taxi
# (DISTRIBUTED BY (pickup_zone_id)), проверяет распределение по сегментам 0 и 1, выполняет
# аналитические запросы (включая co-located JOIN с public.taxi_zones и EXPLAIN), строит дневную
# витрину team17.team17_gvtimofeev_daily, обновляет статистику ANALYZE и удаляет временные объекты.
#
# запуск: на входной ноде team-05-en (171.22.73.82) под пользователем team17
#     bash deploy.sh
# скрипт безопасен для общего кластера: работает только с тремя личными таблицами с префиксом
# team17_gvtimofeev_* и одним временным файлом /srv/gpfdist/team17/taxi_small_gvtimofeev.csv;
# чужие таблицы в схеме team17 и чужие файлы в /srv/gpfdist/team17/ не затрагиваются, пересборка
# постоянных таблиц идет в транзакции BEGIN/COMMIT, а trap EXIT/INT/TERM/HUP убирает временный
# CSV и внешнюю таблицу даже при досрочной ошибке или обрыве SSH.

set -Eeuo pipefail
umask 022
[[ $# == 0 ]] || { echo "Запуск: bash deploy.sh (без аргументов)"; exit 2; }
[[ $(id -un) == team17 && $(hostname -s) == team-05-en ]] || {
  echo "Скрипт запускается на team-05-en под пользователем team17."; exit 1;
}
[[ -n "${HOME:-}" && -d "$HOME" ]] || { echo "ОШИБКА: не определен домашний каталог HOME."; exit 1; }

SCRIPT_DIR="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]:-$0}")" && pwd)"
LOG_DIR="$HOME/hw6-deploy-logs-gvtimofeev"
[[ ! -L "$LOG_DIR" ]] || { echo "ОШИБКА: $LOG_DIR является симлинком, отмена."; exit 1; }
mkdir -p -- "$LOG_DIR"

command -v flock >/dev/null 2>&1 || { echo "ОШИБКА: не найдена утилита flock."; exit 1; }
LOCK_FILE="$LOG_DIR/.deploy_gvtimofeev.lock"
[[ ! -L "$LOCK_FILE" ]] || { echo "ОШИБКА: $LOCK_FILE является симлинком, отмена."; exit 1; }
exec 9>"$LOCK_FILE"
flock -n 9 || { echo "ОШИБКА: другой экземпляр deploy.sh уже запущен."; exit 1; }

LOG="$LOG_DIR/$(date +%Y%m%d-%H%M%S)-$$.log"
[[ ! -L "$LOG" ]] || { echo "ОШИБКА: $LOG является симлинком, отмена."; exit 1; }
exec > >(trap '' INT TERM HUP; exec tee -i -a -- "$LOG") 2>&1
TEE_PID=$!
echo "Лог: $LOG (скрипт: $SCRIPT_DIR/deploy.sh)"

# Строго фиксированные личные пути и имена таблиц (никаких масок для удаления).
readonly SRC_CSV="/srv/gpfdist/taxi_small.csv"
readonly WORK_DIR="/srv/gpfdist/team17"
readonly WORK_CSV="/srv/gpfdist/team17/taxi_small_gvtimofeev.csv"
readonly EXT_TBL="team17.team17_gvtimofeev_ext"
readonly TAXI_TBL="team17.team17_gvtimofeev_taxi"
readonly DAILY_TBL="team17.team17_gvtimofeev_daily"

if [[ -f /usr/cloudberry-db/cloudberry-env.sh ]]; then
  set +euo pipefail
  . /usr/cloudberry-db/cloudberry-env.sh
  set -Eeuo pipefail
fi
unset PGOPTIONS PGSERVICE PGSERVICEFILE
export PGHOST=team-05-nn PGPORT=5432 PGDATABASE=idp PGUSER=team17 PGCONNECT_TIMEOUT=10

command -v psql >/dev/null 2>&1 || { echo "ОШИБКА: не найден клиент psql."; exit 1; }
command -v ss >/dev/null 2>&1 || { echo "ОШИБКА: не найдена утилита ss."; exit 1; }
[[ -f "$SRC_CSV" && -r "$SRC_CSV" && ! -L "$SRC_CSV" ]] || {
  echo "ОШИБКА: не найден читаемый регулярный файл $SRC_CSV."; exit 1;
}
[[ -d "$WORK_DIR" && ! -L "$WORK_DIR" && -w "$WORK_DIR" && -x "$WORK_DIR" ]] || {
  echo "ОШИБКА: каталог $WORK_DIR недоступен для записи."; exit 1;
}
[[ ! -L "$WORK_CSV" && ! -d "$WORK_CSV" ]] || {
  echo "ОШИБКА: по пути $WORK_CSV лежит симлинк или каталог, отмена."; exit 1;
}

PSQL_BASE=(psql -X -v ON_ERROR_STOP=1 -P pager=off -h team-05-nn -p 5432 -U team17 -d idp)

STEP="подготовка"
TMP_CSV=""
CSV_CREATED=0
EXT_CREATED=0

step() { STEP=$1; printf '\n========== %s ==========\n' "$STEP"; }
on_err() {
  local rc=$? err_line=${1:-${BASH_LINENO[0]:-$LINENO}}
  echo "ОШИБКА на этапе: $STEP (строка $err_line). Лог: $LOG" || true
  exit "$rc"
}
on_sig() {
  local rc=$1
  trap '' PIPE
  echo "Прервано сигналом на этапе: $STEP. Запуск уборки..." || true
  exit "$rc"
}
cleanup() {
  trap '' INT TERM HUP ERR PIPE
  set +e
  # Уборка только личных временных объектов, созданных в этом запуске:
  # сначала внешняя таблица в БД (с таймаутами), затем временные файлы в /srv/gpfdist/team17/.
  local drop_failed=0
  if (( EXT_CREATED == 1 )); then
    if ! PGCONNECT_TIMEOUT=10 "${PSQL_BASE[@]}" \
         -c "SET lock_timeout = '10s'; SET statement_timeout = '30s'; DROP EXTERNAL TABLE IF EXISTS $EXT_TBL;" >/dev/null 2>&1; then
      drop_failed=1
    fi
  fi
  if [[ -n "$TMP_CSV" && -f "$TMP_CSV" && ! -L "$TMP_CSV" ]]; then
    rm -f -- "$TMP_CSV" || true
  fi
  if (( CSV_CREATED == 1 )) && [[ -f "$WORK_CSV" && ! -L "$WORK_CSV" ]]; then
    rm -f -- "$WORK_CSV" || true
  fi
  if (( drop_failed == 1 )); then
    echo "ПРЕДУПРЕЖДЕНИЕ: не удалось удалить внешнюю таблицу $EXT_TBL в cleanup." || true
  fi
  exec >&- 2>&-
  wait "${TEE_PID:-}" 2>/dev/null || true
}
trap 'on_err "$LINENO"' ERR
trap 'on_sig 130' INT
trap 'on_sig 143' TERM
trap 'on_sig 129' HUP
trap cleanup EXIT


step "Шаг 1. Подключиться по SSH и проверить psql [team17@team-05-en]"
# ---------------------------------------------------------------------------
# проверяем учетку team17, базу idp, схему team17 и что все три узла кластера в статусе u; выходим через \q
CTX=$("${PSQL_BASE[@]}" -At -F '|' -c "SELECT current_user, current_database(), current_schema();")
echo "Контекст БД: $CTX"
[[ "$CTX" == "team17|idp|team17" ]] || { echo "ОШИБКА: ожидалось team17|idp|team17, получено: $CTX"; exit 1; }

"${PSQL_BASE[@]}" -c "SELECT content, role, status, hostname, port FROM pg_catalog.gp_segment_configuration ORDER BY content, role;"
UP_SEGS=$("${PSQL_BASE[@]}" -At -c "SELECT count(*) FROM pg_catalog.gp_segment_configuration WHERE role = 'p' AND status = 'u' AND content IN (-1, 0, 1);")
[[ "$UP_SEGS" == "3" ]] || { echo "ОШИБКА: не все 3 узла кластера Cloudberry в статусе u (найдено $UP_SEGS)."; exit 1; }

SS_OUT=$(ss -ltn)
grep -qE ':8081([[:space:]]|$)' <<< "$SS_OUT" || { echo "ОШИБКА: файловый сервер gpfdist не слушает порт 8081."; exit 1; }


step "Шаг 2. Подготовить CSV-файл в каталоге gpfdist [team17@team-05-en]"
# ---------------------------------------------------------------------------
# копируем общий файл NYC taxi_small.csv в /srv/gpfdist/team17/ под своим именем, чтобы не пересекаться с командой; права 644 даем для чтения сервису gpfdist, который работает под пользователем team. Заодно фиксируем исходный размер 6.8M (7063247 байт) и 100001 строку -- заголовок и 100000 записей
TMP_CSV=$(mktemp -- "$WORK_DIR/.taxi_small_gvtimofeev.XXXXXX")
cp -T -- "$SRC_CSV" "$TMP_CSV"
chmod 644 -- "$TMP_CSV"
[[ ! -L "$WORK_CSV" && ! -d "$WORK_CSV" ]] || { echo "ОШИБКА: путь $WORK_CSV занят симлинком или каталогом."; exit 1; }
mv -fT -- "$TMP_CSV" "$WORK_CSV"
TMP_CSV=""
CSV_CREATED=1

ls -lh -- "$WORK_CSV"
stat -c '%s bytes' -- "$WORK_CSV"
RAW_LINES=$(wc -l < "$WORK_CSV")
RAW_ROWS=$(( RAW_LINES - 1 ))
echo "Строк в CSV (с заголовком): $RAW_LINES (записей данных: $RAW_ROWS)"
head -n 3 -- "$WORK_CSV"
(( RAW_ROWS > 0 )) || { echo "ОШИБКА: пустой CSV-файл $WORK_CSV."; exit 1; }


step "Шаг 3. Создать внешнюю таблицу поверх gpfdist и проверить чтение [psql]"
# ---------------------------------------------------------------------------
# создаем внешнюю таблицу поверх нашего CSV через gpfdist на team-05-en:8081. Для passenger_count ставим DOUBLE PRECISION, потому что в файле встречаются 1.0 и пустые значения, а для amount_cents -- BIGINT, так как в данных есть отрицательные возвраты. Проверяем, что count(*) выдает 100000 строк, как в исходном файле без заголовка
EXT_CREATED=1
"${PSQL_BASE[@]}" <<'SQL_STEP3'
DROP EXTERNAL TABLE IF EXISTS team17.team17_gvtimofeev_ext;

CREATE EXTERNAL TABLE team17.team17_gvtimofeev_ext (
  pickup_day      DATE,
  pickup_zone_id  INTEGER,
  passenger_count DOUBLE PRECISION,
  trip_distance   DOUBLE PRECISION,
  amount_cents    BIGINT,
  vendor_id       INTEGER,
  pickup_at       TIMESTAMP,
  dropoff_at      TIMESTAMP
)
LOCATION ('gpfdist://team-05-en:8081/team17/taxi_small_gvtimofeev.csv')
FORMAT 'CSV' (HEADER);

SELECT * FROM team17.team17_gvtimofeev_ext LIMIT 5;
SQL_STEP3

EXT_ROWS=$("${PSQL_BASE[@]}" -At -c "SELECT count(*) FROM $EXT_TBL;")
echo "ext_rows: $EXT_ROWS"
[[ "$EXT_ROWS" == "$RAW_ROWS" ]] || {
  echo "ОШИБКА: число строк во внешней таблице ($EXT_ROWS) не совпало с CSV ($RAW_ROWS)."; exit 1;
}


step "Шаг 4. Создать внутреннюю распределенную таблицу и загрузить данные [psql]"
# ---------------------------------------------------------------------------
# переливаем все 100000 строк в распределенную таблицу -- сегменты тянут CSV из gpfdist параллельно -- и сверяем count(*)
# Оборачиваем в транзакцию BEGIN/COMMIT: при сбое INSERT прежняя таблица не пострадает.
"${PSQL_BASE[@]}" <<'SQL_STEP4'
BEGIN;
DROP TABLE IF EXISTS team17.team17_gvtimofeev_taxi;

CREATE TABLE team17.team17_gvtimofeev_taxi (
  pickup_day      DATE,
  pickup_zone_id  INTEGER,
  passenger_count DOUBLE PRECISION,
  trip_distance   DOUBLE PRECISION,
  amount_cents    BIGINT,
  vendor_id       INTEGER,
  pickup_at       TIMESTAMP,
  dropoff_at      TIMESTAMP
)
DISTRIBUTED BY (pickup_zone_id);

INSERT INTO team17.team17_gvtimofeev_taxi
SELECT * FROM team17.team17_gvtimofeev_ext;
COMMIT;
SQL_STEP4

TAXI_ROWS=$("${PSQL_BASE[@]}" -At -c "SELECT count(*) FROM $TAXI_TBL;")
echo "taxi_rows: $TAXI_ROWS"
[[ "$TAXI_ROWS" == "$RAW_ROWS" ]] || {
  echo "ОШИБКА: число строк в $TAXI_TBL ($TAXI_ROWS) не совпало с CSV ($RAW_ROWS)."; exit 1;
}


step "Шаг 5. Проверить распределение строк по сегментам [psql]"
# ---------------------------------------------------------------------------
# проверяем сегменты по скрытой колонке gp_segment_id и перекос max/min: оба сегмента заполнены ровно, перекос 1.203x заметно ниже 2x
"${PSQL_BASE[@]}" <<'SQL_STEP5'
SELECT gp_segment_id,
       count(*) AS rows_cnt,
       round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct
FROM team17.team17_gvtimofeev_taxi
GROUP BY gp_segment_id
ORDER BY gp_segment_id;

SELECT min(rows_cnt) AS min_seg,
       max(rows_cnt) AS max_seg,
       round(max(rows_cnt)::numeric / nullif(min(rows_cnt), 0), 3) AS skew_ratio
FROM (
  SELECT gp_segment_id, count(*) AS rows_cnt
  FROM team17.team17_gvtimofeev_taxi
  GROUP BY gp_segment_id
) s;

SELECT pickup_day, count(*) AS cnt FROM team17.team17_gvtimofeev_taxi GROUP BY 1 ORDER BY 1;
SELECT vendor_id, count(*) AS cnt FROM team17.team17_gvtimofeev_taxi GROUP BY 1 ORDER BY 1;
SQL_STEP5

SEG_CHECK=$("${PSQL_BASE[@]}" -At -F '|' -c "
SELECT count(*) AS seg_cnt,
       coalesce(sum(rows_cnt), 0) AS total_cnt,
       (max(rows_cnt)::numeric / nullif(min(rows_cnt), 0) <= 2.0)::text AS skew_ok
FROM (
  SELECT gp_segment_id, count(*) AS rows_cnt
  FROM $TAXI_TBL
  WHERE gp_segment_id IN (0, 1)
  GROUP BY gp_segment_id
) s;")
echo "Проверка сегментов (seg_cnt|total_cnt|skew_ok): $SEG_CHECK"
[[ "$SEG_CHECK" == "2|${RAW_ROWS}|true" ]] || {
  echo "ОШИБКА: некорректное распределение по сегментам ($SEG_CHECK)."; exit 1;
}


step "Шаг 6. Выполнить аналитические запросы [psql]"
# ---------------------------------------------------------------------------
# по выручке и среднему чеку с большим отрывом лидируют аэропорты JFK и LaGuardia, а дальше идут центральные зоны Манхэттена с короткими поездками
TOP_ZONES=$("${PSQL_BASE[@]}" <<'SQL_Q1'
SELECT z.borough,
       z.zone,
       count(*) AS trips_cnt,
       round(sum(t.amount_cents) / 100.0, 2) AS revenue_usd,
       round(avg(t.trip_distance)::numeric, 2) AS avg_distance,
       round(avg(t.amount_cents) / 100.0, 2) AS avg_fare_usd
FROM team17.team17_gvtimofeev_taxi t
JOIN public.taxi_zones z
  ON t.pickup_zone_id = z.location_id
WHERE t.amount_cents > 0 AND t.trip_distance > 0
GROUP BY z.borough, z.zone
ORDER BY revenue_usd DESC
LIMIT 10;
SQL_Q1
)
echo "$TOP_ZONES"
grep -Fq 'JFK Airport' <<< "$TOP_ZONES" || { echo "ОШИБКА: в топ-10 зон не найден JFK Airport."; exit 1; }

# видим в плане GPORCA, что оба Seq Scan уходят прямо в Hash Join без Redistribute Motion и Broadcast Motion до джойна -- по сети уже после частичной агрегации пересылается всего 6 строк по районам
PLAN_OUT=$("${PSQL_BASE[@]}" <<'SQL_EXPLAIN'
EXPLAIN
SELECT z.borough, count(*)
FROM team17.team17_gvtimofeev_taxi t
JOIN public.taxi_zones z ON t.pickup_zone_id = z.location_id
GROUP BY z.borough;
SQL_EXPLAIN
)
echo "$PLAN_OUT"
grep -Fq 'Hash Join' <<< "$PLAN_OUT" || { echo "ОШИБКА: в EXPLAIN не найден Hash Join."; exit 1; }
grep -Eq 'Hash Cond: \((t\.pickup_zone_id = z\.location_id|z\.location_id = t\.pickup_zone_id)\)' <<< "$PLAN_OUT" || {
  echo "ОШИБКА: в EXPLAIN не подтвержден Hash Cond по pickup_zone_id = location_id."; exit 1;
}
if grep -qE 'Broadcast Motion|Redistribute Motion' <<< "${PLAN_OUT#*Hash Join}"; then
  echo "ОШИБКА: в EXPLAIN обнаружен Motion внутри поддерева Hash Join (join не локальный)."; exit 1
fi

# по часам виден новогодний ночной пик в 00-02 со спадом к 05 утра и дневным максимумом в 12, а длинные аэропортовые поездки приходятся на 05-06 и 22-23. из 100000 строк валидных поездок 96787
"${PSQL_BASE[@]}" <<'SQL_Q2'
SELECT extract(hour FROM pickup_at)::int AS pickup_hour,
       count(*) AS trips_cnt,
       round(sum(amount_cents) / 100.0, 2) AS revenue_usd,
       round(avg(trip_distance)::numeric, 2) AS avg_distance,
       round(avg(amount_cents) / 100.0, 2) AS avg_fare_usd
FROM team17.team17_gvtimofeev_taxi
WHERE amount_cents > 0 AND trip_distance > 0
GROUP BY 1
ORDER BY 1;

SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE amount_cents > 0 AND trip_distance > 0) AS valid_trips,
       count(*) FILTER (WHERE amount_cents <= 0) AS non_positive_amount,
       count(*) FILTER (WHERE trip_distance <= 0) AS non_positive_distance
FROM team17.team17_gvtimofeev_taxi;
SQL_Q2

VALID_TRIPS=$("${PSQL_BASE[@]}" -At -c "SELECT count(*) FROM $TAXI_TBL WHERE amount_cents > 0 AND trip_distance > 0;")
[[ "$VALID_TRIPS" =~ ^[0-9]+$ ]] && (( VALID_TRIPS > 0 )) || {
  echo "ОШИБКА: нет валидных поездок в $TAXI_TBL ($VALID_TRIPS)."; exit 1;
}


step "Шаг 7. Создать витрину-агрегат по дням [psql]"
# ---------------------------------------------------------------------------
# собираем дневную витрину team17_gvtimofeev_daily через CTAS только по валидным поездкам: в таблице 6 строк по датам, и сумма trips_cnt сходится с valid_trips из шага 6
"${PSQL_BASE[@]}" <<'SQL_STEP7'
BEGIN;
DROP TABLE IF EXISTS team17.team17_gvtimofeev_daily;

CREATE TABLE team17.team17_gvtimofeev_daily AS
SELECT pickup_day,
       count(*) AS trips_cnt,
       round(sum(amount_cents) / 100.0, 2) AS revenue_usd,
       round(avg(trip_distance)::numeric, 2) AS avg_distance,
       round(avg(amount_cents) / 100.0, 2) AS avg_fare_usd
FROM team17.team17_gvtimofeev_taxi
WHERE amount_cents > 0 AND trip_distance > 0
GROUP BY pickup_day
DISTRIBUTED BY (pickup_day);
COMMIT;

SELECT * FROM team17.team17_gvtimofeev_daily ORDER BY pickup_day;
SQL_STEP7

DAILY_SUM=$("${PSQL_BASE[@]}" -At -c "SELECT coalesce(sum(trips_cnt), 0) FROM $DAILY_TBL;")
echo "Сумма trips_cnt в витрине: $DAILY_SUM (ожидалось: $VALID_TRIPS)"
[[ "$DAILY_SUM" == "$VALID_TRIPS" ]] || {
  echo "ОШИБКА: сумма trips_cnt в витрине ($DAILY_SUM) не совпала с valid_trips ($VALID_TRIPS)."; exit 1;
}


step "Шаг 8. Обновить статистику, замерить размеры и убрать временные файлы [psql -> team17@team-05-en]"
# ---------------------------------------------------------------------------
# обновляем статистику планировщика через ANALYZE на обеих таблицах, смотрим их размер в БД и удаляем внешнюю таблицу team17_gvtimofeev_ext. по \dt+ и \dE+ проверяем, что в списке только постоянные таблицы, после чего выходим из psql
"${PSQL_BASE[@]}" <<'SQL_STEP8'
ANALYZE team17.team17_gvtimofeev_taxi;
ANALYZE team17.team17_gvtimofeev_daily;

SELECT 'team17_gvtimofeev_taxi' AS table_name,
       pg_size_pretty(pg_relation_size('team17.team17_gvtimofeev_taxi')) AS table_size,
       pg_size_pretty(pg_total_relation_size('team17.team17_gvtimofeev_taxi')) AS total_size
UNION ALL
SELECT 'team17_gvtimofeev_daily',
       pg_size_pretty(pg_relation_size('team17.team17_gvtimofeev_daily')),
       pg_size_pretty(pg_total_relation_size('team17.team17_gvtimofeev_daily'));

DROP EXTERNAL TABLE team17.team17_gvtimofeev_ext;

\dt+ team17.team17_gvtimofeev_*
\dE+ team17.team17_gvtimofeev_*
SQL_STEP8
EXT_CREATED=0

EXT_LEFT=$("${PSQL_BASE[@]}" -At -c "SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'team17' AND c.relname = 'team17_gvtimofeev_ext';")
[[ "$EXT_LEFT" == "0" ]] || { echo "ОШИБКА: внешняя таблица $EXT_TBL осталась в схеме team17."; exit 1; }

# удаляем временный CSV и проверяем, что его больше нет в каталоге
rm -f -- "$WORK_CSV"
CSV_CREATED=0
[[ ! -e "$WORK_CSV" && ! -L "$WORK_CSV" ]] || { echo "ОШИБКА: временный файл $WORK_CSV не удалился."; exit 1; }
ls -la -- "$WORK_DIR"

echo
echo "Готово: загрузка через gpfdist, распределение ($SEG_CHECK), аналитика, витрина $DAILY_TBL,"
echo "ANALYZE и уборка временных объектов ($EXT_TBL и $WORK_CSV) успешно выполнены."
echo "Лог сохранен: $LOG"
