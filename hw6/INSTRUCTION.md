# HW6: загрузка и аналитика данных в Apache Cloudberry через gpfdist (team-17, gvtimofeev)

**Стенд:** уже развернутый кластер Apache Cloudberry 2.2.0 (форк Greenplum на базе PostgreSQL 14.10): координатор и два сегмента. Подключаемся по SSH как `team17@171.22.73.82`, работаем в базе `idp` и схеме `team17`. Поскольку в схеме `team17` работают и другие участники команды, все свои таблицы делаем с префиксом `team17_gvtimofeev` (внешняя `team17_gvtimofeev_ext`, основная `team17_gvtimofeev_taxi`, дневная витрина `team17_gvtimofeev_daily`), а временный CSV называем `taxi_small_gvtimofeev.csv`.

| Хост | IP | Роль в кластере Cloudberry |
|---|---|---|
| `team-05-en` | `10.5.0.10` | SSH-вход, клиент psql, файловый сервер gpfdist (:8081) |
| `team-05-nn` | `10.5.0.11` | Координатор Apache Cloudberry (content = -1, :5432) |
| `team-05-00` | `10.5.0.12` | Сегмент 0 (content = 0, :6000) |
| `team-05-01` | `10.5.0.13` | Сегмент 1 (content = 1, :6000) |

В заголовках указаны пользователь и нода. После `ssh`, `psql` или `\q` дожидаемся нового приглашения, затем вводим следующий блок.

## Шаг 1. Подключиться по SSH и проверить psql — [свой компьютер] → [team17@team-05-en] → [psql]

```bash
ssh -i "<private_ssh>" team17@171.22.73.82
```

`<private_ssh>` заменяем путем к приватному SSH-ключу `team17` (например, `~/.ssh/team17_key` на Linux/macOS или `$HOME\.ssh\team17_key` в PowerShell). Следующие команды выполняем после появления приглашения `team17@team-05-en`.

```bash
psql
```

В `~/.profile` уже выставлены PGHOST=team-05-nn, PGDATABASE=idp и PGUSER=team17, поэтому `psql` подключается сразу. Если `psql` не находится или не проходит вход, подгружаем окружение вручную: `source /usr/cloudberry-db/cloudberry-env.sh && psql -h team-05-nn -U team17 -d idp`.

```sql
SELECT current_user, current_database(), current_schema();
SELECT content, role, status, hostname, port
FROM gp_segment_configuration
ORDER BY content, role;
\q
```

-> проверяем учетку team17, базу idp, схему team17 и что все три узла кластера в статусе u; выходим через \q

```text
 current_user | current_database | current_schema
--------------+------------------+----------------
 team17       | idp              | team17

 content | role | status |  hostname  | port
---------+------+--------+------------+------
      -1 | p    | u      | team-05-nn | 5432
       0 | p    | u      | team-05-00 | 6000
       1 | p    | u      | team-05-01 | 6000
```

## Шаг 2. Подготовить CSV-файл в каталоге gpfdist — [team17@team-05-en]

```bash
cp /srv/gpfdist/taxi_small.csv /srv/gpfdist/team17/taxi_small_gvtimofeev.csv
chmod 644 /srv/gpfdist/team17/taxi_small_gvtimofeev.csv
ls -lh /srv/gpfdist/team17/taxi_small_gvtimofeev.csv
stat -c '%s bytes' /srv/gpfdist/team17/taxi_small_gvtimofeev.csv
wc -l /srv/gpfdist/team17/taxi_small_gvtimofeev.csv
head -n 3 /srv/gpfdist/team17/taxi_small_gvtimofeev.csv
```

-> копируем общий файл NYC taxi_small.csv в /srv/gpfdist/team17/ под своим именем, чтобы не пересекаться с командой; права 644 даем для чтения сервису gpfdist, который работает под пользователем team. Заодно фиксируем исходный размер 6.8M (7063247 байт) и 100001 строку -- заголовок и 100000 записей

```text
-rw-r--r-- 1 team17 team17 6.8M Dec  6 14:40 /srv/gpfdist/team17/taxi_small_gvtimofeev.csv
7063247 bytes
100001 /srv/gpfdist/team17/taxi_small_gvtimofeev.csv
pickup_day,pickup_zone_id,passenger_count,trip_distance,amount_cents,vendor_id,pickup_at,dropoff_at
2024-01-01,186,1.0,1.72,2270,2,2024-01-01 00:57:55,2024-01-01 01:17:43
2024-01-01,140,1.0,1.8,1875,1,2024-01-01 00:03:00,2024-01-01 00:09:36
```

## Шаг 3. Создать внешнюю таблицу поверх gpfdist и проверить чтение — [team17@team-05-en] → [psql]

```bash
psql
```

```sql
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

SELECT count(*) AS ext_rows FROM team17.team17_gvtimofeev_ext;
SELECT * FROM team17.team17_gvtimofeev_ext LIMIT 5;
```

-> создаем внешнюю таблицу поверх нашего CSV через gpfdist на team-05-en:8081. Для passenger_count ставим DOUBLE PRECISION, потому что в файле встречаются 1.0 и пустые значения, а для amount_cents -- BIGINT, так как в данных есть отрицательные возвраты. Проверяем, что count(*) выдает 100000 строк, как в исходном файле без заголовка

## Шаг 4. Создать внутреннюю распределенную таблицу и загрузить данные — [psql]

```sql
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

SELECT count(*) AS taxi_rows FROM team17.team17_gvtimofeev_taxi;
```

-> переливаем все 100000 строк в распределенную таблицу -- сегменты тянут CSV из gpfdist параллельно -- и сверяем count(*)

Ключ `DISTRIBUTED BY (pickup_zone_id)` выбираем по двум причинам:

- Локальный JOIN без пересылки по сети: справочник `public.taxi_zones` уже распределен по `location_id` типа INTEGER, поэтому с `pickup_zone_id` того же типа INTEGER таблицы джойнятся локально на каждом сегменте без redistribution -- это видно в EXPLAIN на шаге 6
- Ровное распределение по сегментам: в NYC 265 зон, поэтому строки делятся между сегментами 0 и 1 с перекосом 1.203x; для сравнения, у `pickup_day` 70.5% строк приходится на 2024-01-01 (>= 2.39x), а у `vendor_id` 77.1% идет на vendor 2 (>= 3.37x)

## Шаг 5. Проверить распределение строк по сегментам — [psql]

```sql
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
```

-> проверяем сегменты по скрытой колонке gp_segment_id и перекос max/min: оба сегмента заполнены ровно, перекос 1.203x заметно ниже 2x

```text
 gp_segment_id | rows_cnt |  pct
---------------+----------+-------
             0 |    45385 | 45.39
             1 |    54615 | 54.62

 min_seg | max_seg | skew_ratio
---------+---------+------------
   45385 |   54615 |      1.203
```

Для проверки смотрим распределение по альтернативным ключам `pickup_day` и `vendor_id`:

```sql
SELECT pickup_day, count(*) AS cnt FROM team17.team17_gvtimofeev_taxi GROUP BY 1 ORDER BY 1;
SELECT vendor_id, count(*) AS cnt FROM team17.team17_gvtimofeev_taxi GROUP BY 1 ORDER BY 1;
```

```text
 pickup_day |  cnt
------------+-------
 2002-12-31 |     2
 2009-01-01 |     1
 2023-12-31 |    10
 2024-01-01 | 70495
 2024-01-02 | 29491
 2024-01-03 |     1

 vendor_id |  cnt
-----------+-------
         1 | 22872
         2 | 77128
```

## Шаг 6. Выполнить аналитические запросы — [psql]

Запрос 1 -- топ-10 зон посадки по выручке через JOIN со справочником `public.taxi_zones` (отфильтровываем возвраты и нулевые дистанции):

```sql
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
```

-> по выручке и среднему чеку с большим отрывом лидируют аэропорты JFK и LaGuardia, а дальше идут центральные зоны Манхэттена с короткими поездками

```text
  borough  |             zone             | trips_cnt | revenue_usd | avg_distance | avg_fare_usd
-----------+------------------------------+-----------+-------------+--------------+--------------
 Queens    | JFK Airport                  |      7697 |   621358.29 |        16.08 |        80.73
 Queens    | LaGuardia Airport            |      3818 |   237531.53 |         9.56 |        62.21
 Manhattan | Midtown Center               |      3948 |   104177.07 |         3.14 |        26.39
 Manhattan | Penn Station/Madison Sq West |      4199 |   102073.65 |         2.64 |        24.31
 Manhattan | Times Sq/Theatre District    |      2953 |    99128.24 |         4.63 |        33.57
 Manhattan | Midtown East                 |      3264 |    79054.49 |         2.79 |        24.22
 Manhattan | Clinton East                 |      3002 |    78988.57 |         3.21 |        26.31
 Manhattan | East Chelsea                 |      2679 |    72132.00 |         3.03 |        26.92
 Manhattan | Midtown North                |      2522 |    70908.10 |         3.51 |        28.12
 Manhattan | Murray Hill                  |      2860 |    69606.94 |         2.70 |        24.34
```

Проверяем план этого JOIN командой `EXPLAIN`:

```sql
EXPLAIN
SELECT z.borough, count(*)
FROM team17.team17_gvtimofeev_taxi t
JOIN public.taxi_zones z ON t.pickup_zone_id = z.location_id
GROUP BY z.borough;
```

-> видим в плане GPORCA, что оба Seq Scan уходят прямо в Hash Join без Redistribute Motion и Broadcast Motion до джойна -- по сети уже после частичной агрегации пересылается всего 6 строк по районам

```text
 Gather Motion 2:1  (slice1; segments: 2)  (cost=0.00..881.10 rows=8 width=16)
   ->  Finalize HashAggregate  (cost=0.00..881.10 rows=4 width=16)
         Group Key: z.borough
         ->  Redistribute Motion 2:2  (slice2; segments: 2)  (cost=0.00..881.10 rows=6 width=16)
               Hash Key: z.borough
               ->  Streaming Partial HashAggregate  (cost=0.00..881.10 rows=6 width=16)
                     Group Key: z.borough
                     ->  Hash Join  (cost=0.00..875.01 rows=50000 width=8)
                           Hash Cond: (t.pickup_zone_id = z.location_id)
                           ->  Seq Scan on team17_gvtimofeev_taxi t  (cost=0.00..433.37 rows=50000 width=4)
                           ->  Hash  (cost=431.01..431.01 rows=133 width=12)
                                 ->  Seq Scan on taxi_zones z  (cost=0.00..431.01 rows=133 width=12)
 Optimizer: GPORCA
```

Запрос 2 -- профиль спроса по часам суток, а заодно счетчик возвратов и нулевых дистанций:

```sql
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
```

-> по часам виден новогодний ночной пик в 00-02 со спадом к 05 утра и дневным максимумом в 12, а длинные аэропортовые поездки приходятся на 05-06 и 22-23. из 100000 строк валидных поездок 96787

```text
 pickup_hour | trips_cnt | revenue_usd | avg_distance | avg_fare_usd
-------------+-----------+-------------+--------------+--------------
           0 |      6273 |   181731.97 |         3.38 |        28.97
           1 |      5956 |   163643.09 |         3.09 |        27.48
           2 |      5483 |   148438.26 |         3.20 |        27.07
           3 |      3976 |   108041.37 |         3.43 |        27.17
           4 |      2235 |    64629.71 |         3.97 |        28.92
           5 |      1557 |    57284.52 |         5.89 |        36.79
           6 |      2132 |    79062.99 |         6.21 |        37.08
           7 |      3497 |   120387.46 |         5.47 |        34.43
           8 |      4279 |   132875.25 |         5.02 |        31.05
           9 |      5021 |   150236.81 |         4.24 |        29.92
          10 |      5942 |   176937.53 |         4.20 |        29.78
          11 |      6828 |   190872.05 |         3.73 |        27.95
          12 |      7492 |   214025.15 |         3.84 |        28.57
          13 |      6175 |   181376.45 |         4.05 |        29.37
          14 |      3719 |   116606.55 |         4.46 |        31.35
          15 |      3865 |   125610.78 |         4.68 |        32.50
          16 |      4013 |   134345.66 |         4.75 |        33.48
          17 |      3566 |   112335.24 |         4.36 |        31.50
          18 |      3379 |   107561.93 |         4.50 |        31.83
          19 |      3088 |   102209.59 |         4.86 |        33.10
          20 |      2669 |    89971.51 |         4.89 |        33.71
          21 |      2230 |    76558.43 |         5.14 |        34.33
          22 |      2018 |    80349.14 |         6.37 |        39.82
          23 |      1394 |    60288.98 |         7.21 |        43.25

 total_rows | valid_trips | non_positive_amount | non_positive_distance
------------+-------------+---------------------+-----------------------
     100000 |       96787 |                1598 |                  1811
```

## Шаг 7. Создать витрину-агрегат по дням — [psql]

```sql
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

SELECT * FROM team17.team17_gvtimofeev_daily ORDER BY pickup_day;
```

-> собираем дневную витрину team17_gvtimofeev_daily через CTAS только по валидным поездкам: в таблице 6 строк по датам, и сумма trips_cnt сходится с valid_trips из шага 6

```text
 pickup_day | trips_cnt | revenue_usd | avg_distance | avg_fare_usd
------------+-----------+-------------+--------------+--------------
 2002-12-31 |         1 |       10.50 |         0.63 |        10.50
 2009-01-01 |         1 |        9.40 |         0.46 |         9.40
 2023-12-31 |        10 |      224.62 |         2.60 |        22.46
 2024-01-01 |     68124 |  2123821.69 |         4.31 |        31.18
 2024-01-02 |     28650 |   851296.21 |         4.23 |        29.71
 2024-01-03 |         1 |       18.00 |         1.41 |        18.00
```

## Шаг 8. Обновить статистику, замерить размеры и убрать временные файлы — [psql] → [team17@team-05-en]

```sql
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
\q
```

-> обновляем статистику планировщика через ANALYZE на обеих таблицах, смотрим их размер в БД и удаляем внешнюю таблицу team17_gvtimofeev_ext. по \dt+ и \dE+ проверяем, что в списке только постоянные таблицы, после чего выходим из psql

```text
       table_name        | table_size | total_size
-------------------------+------------+------------
 team17_gvtimofeev_taxi  | 8256 kB    | 8448 kB
 team17_gvtimofeev_daily | 64 kB      | 160 kB
```

```bash
rm -f /srv/gpfdist/team17/taxi_small_gvtimofeev.csv
ls -la /srv/gpfdist/team17/
```

-> удаляем временный CSV и проверяем, что его больше нет в каталоге

## Самопроверка

| Пункт | Фактический результат |
|---|---|
| Размер сырых данных (CSV) | 6.8M (7 063 247 байт), 100 001 строка (1 заголовок + 100 000 записей) |
| Число строк (`ext` / `taxi`) | 100 000 / 100 000 |
| Распределение по сегментам | сегмент 0: 45 385 (45.39%), сегмент 1: 54 615 (54.62%), перекос 1.203x |
| Размер данных в БД (`total_size`) | `team17_gvtimofeev_taxi`: 8448 kB, `team17_gvtimofeev_daily`: 160 kB |
| Уборка | внешняя таблица удалена (`\dE+` пуст), CSV из `/srv/gpfdist/team17/` удален |
