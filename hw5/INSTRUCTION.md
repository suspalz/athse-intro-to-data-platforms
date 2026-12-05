# HW5: оркестрация обработки данных в Apache Spark через Prefect (team-17)

**Стенд:** четыре ВМ Vagrant из ДЗ1-ДЗ4 (папка `hw1/lab`) с теми же именами, адресами и пользователями (`team`, `hadoop`), что на выданном кластере. На ВМ уже установлены Java 11, Hadoop 3.4.0 (HDFS, YARN, JobHistoryServer), Hive 4.0.0-alpha-2 с внешним Postgres Metastore и Spark 3.5.9 на edge. На выданном кластере команды те же; отличаются вход на edge (шаг 0) и SSH-туннель (шаг 9).

| Хост | IP | Роли после ДЗ5 |
|---|---|---|
| `team-17-en` | `10.17.0.10` | edge: клиент Hadoop, Hive Metastore, HiveServer2, Beeline, Spark 3.5.9, Prefect 3 (:4200) |
| `team-17-nn` | `10.17.0.11` | NameNode, SecondaryNameNode, DataNode, ResourceManager, NodeManager, JobHistoryServer |
| `team-17-00` | `10.17.0.12` | DataNode, NodeManager |
| `team-17-01` | `10.17.0.13` | DataNode, NodeManager, PostgreSQL 16 (metastore) |

В заголовках указаны пользователь и нода. После `ssh`, `sudo` или `beeline` дожидаемся нового приглашения, затем вводим следующий блок.

## Шаг 0. Зайти на edge — [свой компьютер]

- Локальный стенд Vagrant (из папки `hw1/lab`): `ssh -i keys\user_key team@10.17.0.10`
- Выданный кластер: `ssh -i "<private_ssh>" team@178.236.27.243`

`<private_ssh>` заменяется путем к приватному SSH-ключу. Следующие команды выполняются после появления приглашения `team@team-17-en`.

## Шаг 1. Поставить python3-venv и проверить кластер — [team@edge] → [hadoop@edge]

```bash
sudo apt update
sudo apt install -y python3-venv
```

-> ставим python3-venv под team, так как у hadoop нет sudo; в Ubuntu 24.04 pip не дает ставить пакеты глобально, поэтому для Prefect делаем отдельный venv

```bash
sudo -i -u hadoop
```

-> переходим под пользователя hadoop -- дальше вся работа с кластером и Prefect идет под ним

Дожидаемся приглашения `hadoop@team-17-en`.

```bash
source ~/.profile
java -version
python3 --version
spark-submit --version
hdfs dfsadmin -safemode get
yarn node -list -all
hdfs dfs -ls -h /apps/spark/spark-3.5.9-jars.zip
ss -ltn | grep -E ':(9083|5433)\b'
```

-> проверяем базу из ДЗ1-ДЗ4: Java 11, Python 3.12 и Spark 3.5.9, Safe mode is OFF, все 3 NodeManager в статусе RUNNING, архив spark-3.5.9-jars.zip в HDFS и открытые порты Hive 9083 и 5433. Если чего-то не хватает или сервисы не отвечают -- смотрим прошлые ДЗ или запускаем демоны ниже

Если ВМ перезагружались и сервисы остановлены, запускаем Hadoop и Hive вручную -- автозапуска у них нет:

```bash
ssh team-17-nn 'source ~/.profile && /home/hadoop/hadoop-3.4.0/sbin/start-dfs.sh && /home/hadoop/hadoop-3.4.0/sbin/start-yarn.sh && /home/hadoop/hadoop-3.4.0/bin/mapred --daemon start historyserver'
```

```bash
mkdir -p ~/hive-logs
tmux new -d -s hive-metastore '. ~/.profile && hive --service metastore -p 9083 >> ~/hive-logs/metastore.log 2>&1'
sleep 10
tmux new -d -s hive-server2 '. ~/.profile && hive --service hiveserver2 >> ~/hive-logs/hiveserver2.log 2>&1'
```

Через 30-40 секунд проверяем, что сервисы поднялись:

```bash
ss -ltn | grep -E ':(9083|5433)\b'
```

-> ждем, пока откроются порты 9083 для Metastore и 5433 для HiveServer2; при необходимости повторяем проверку safemode и YARN из блока выше

## Шаг 2. Создать venv и поставить Prefect 3 — [hadoop@edge]

```bash
python3 -m venv ~/prefect-venv
~/prefect-venv/bin/pip install --upgrade pip setuptools
~/prefect-venv/bin/pip install "prefect>=3,<4"
```

-> создаем виртуальное окружение ~/prefect-venv, обновляем pip, ставим setuptools и Prefect 3

```bash
SITE_PACKAGES=$(~/prefect-venv/bin/python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')
PY4J_ZIP=$(ls "$SPARK_HOME"/python/lib/py4j-*-src.zip)
printf '%s\n%s\n' "$SPARK_HOME/python" "$PY4J_ZIP" > "$SITE_PACKAGES/spark_home.pth"
cat "$SITE_PACKAGES/spark_home.pth"
```

-> подключаем в venv кластерный PySpark из SPARK_HOME через spark_home.pth, а не ставим второй pyspark из PyPI -- так версия точно совпадает со Spark 3.5.9

Проверяем, что оба пакета импортируются из нового venv и CLI отвечает:

```bash
~/prefect-venv/bin/python -c "import prefect, pyspark; print('Prefect:', prefect.__version__, '| PySpark:', pyspark.__version__)"
~/prefect-venv/bin/prefect version
```

## Шаг 3. Настроить и запустить сервер Prefect — [hadoop@edge]

```bash
~/prefect-venv/bin/prefect config set PREFECT_API_URL="http://127.0.0.1:4200/api"
~/prefect-venv/bin/prefect config set PREFECT_SERVER_DATABASE_TIMEOUT=60.0
~/prefect-venv/bin/prefect config set PREFECT_SERVER_DATABASE_CONNECTION_TIMEOUT=30.0
~/prefect-venv/bin/prefect config set PREFECT_API_REQUEST_TIMEOUT=60.0
~/prefect-venv/bin/prefect config view
```

-> переключаем клиент на локальный сервер вместо встроенного временного и задаем таймауты БД и API с запасом, чтобы на одноядерной edge-ноде запросы не отваливались во время старта JVM у Spark

```bash
mkdir -p ~/prefect-logs
tmux new -d -s prefect-server '. ~/.profile && ~/prefect-venv/bin/prefect server start --host 127.0.0.1 --port 4200 >> ~/prefect-logs/server.log 2>&1'
```

-> запускаем сервер в фоновой сессии tmux и слушаем только локальный интерфейс -- наружу порт не светим, к Web UI подключаемся через SSH-туннель

Ждем старта сервера и проверяем, что порт слушается и API отвечает true:

```bash
sleep 15
ss -ltn | grep ':4200\b'
curl -fsS http://127.0.0.1:4200/api/health && echo
```

## Шаг 4. Подготовить данные и загрузить их в HDFS — [hadoop@edge]

Готовим небольшой тестовый набор: справочник товаров со ставками НДС (10% и 20%) и заказы за два дня. В первый файл с заказами намеренно кладем пару битых строк, чтобы проверить очистку в Spark:

```bash
mkdir -p ~/hw5-data/products ~/hw5-data/orders

cat > ~/hw5-data/products/products.csv <<'CSV'
product_id,product_name,category,vat_rate
501,Laptop_Pro,electronics,20
502,SQL_Handbook,books,10
503,Winter_Jacket,clothes,20
504,Coffee_Beans,groceries,10
505,Wireless_Mouse,electronics,20
CSV

cat > ~/hw5-data/orders/orders_2026-11-01.csv <<'CSV'
order_id,event_ts,product_id,city,qty,unit_price
3001,2026-11-01 09:15:00,501,Moscow,1,80000.00
3002,2026-11-01 11:40:00,505,Moscow,2,2500.00
3003,2026-11-01 14:10:00,502,Kazan,3,1200.00
corrupted_csv_line_without_delimiters
3004,2026-11-01 17:25:00,503,Saint-Petersburg,two,12000.00
3005,2026-11-01 19:05:00,503,Saint-Petersburg,1,12000.00
CSV

cat > ~/hw5-data/orders/orders_2026-11-02.csv <<'CSV'
order_id,event_ts,product_id,city,qty,unit_price
4001,2026-11-02 10:00:00,504,Moscow,4,900.00
4002,2026-11-02 12:30:00,502,Novosibirsk,2,1200.00
4003,2026-11-02 15:20:00,505,Kazan,3,2500.00
4004,2026-11-02 18:45:00,503,Moscow,2,12000.00
CSV
```

Теперь загружаем эти CSV в HDFS и проверяем, что файлы на месте:

```bash
hdfs dfs -mkdir -p /hw5/raw/products /hw5/raw/orders
hdfs dfs -put -f ~/hw5-data/products/products.csv /hw5/raw/products/
hdfs dfs -put -f ~/hw5-data/orders/orders_*.csv /hw5/raw/orders/
hdfs dfs -ls -R /hw5/raw
```

-> флаг -f перезаписывает файлы при повторном запуске, поэтому каталог не приходится чистить вручную

## Шаг 5. Написать поток Prefect — [hadoop@edge]

```bash
mkdir -p ~/hw5-prefect
cat > ~/hw5-prefect/spark_etl_flow.py <<'PY'
import os
import sys
from decimal import Decimal

from prefect import flow, task
from prefect.cache_policies import NO_CACHE
from prefect.logging import get_run_logger
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

RAW_REL_PATH = "/hw5/raw"
TARGET_DB = "hw5"
TARGET_TABLE = "hw5.category_daily_sales"


@task(name="1-start-spark-on-yarn", cache_policy=NO_CACHE)
def start_spark_session() -> SparkSession:
    logger = get_run_logger()
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["PYSPARK_PYTHON"] = "python3"

    spark = (
        SparkSession.builder
        .appName("hw5-prefect-spark-yarn")
        .master("yarn")
        .enableHiveSupport()
        .getOrCreate()
    )
    master = spark.sparkContext.master
    app_id = spark.sparkContext.applicationId
    metastore_uri = spark._jsc.hadoopConfiguration().get("hive.metastore.uris")
    logger.info(
        "Spark session ready: version=%s, master=%s, app_id=%s, metastore=%s",
        spark.version, master, app_id, metastore_uri,
    )
    if master != "yarn":
        raise RuntimeError(f"Expected Spark master 'yarn', got '{master}'")
    return spark


@task(name="2-connect-to-hdfs", cache_policy=NO_CACHE)
def connect_to_hdfs(spark: SparkSession, raw_rel_path: str) -> str:
    logger = get_run_logger()
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
    default_fs = fs.getUri().toString().rstrip("/")
    if not default_fs.startswith("hdfs://"):
        raise RuntimeError(f"Expected HDFS defaultFS, got '{default_fs}'")

    base_uri = f"{default_fs}{raw_rel_path}"
    logger.info("Connected to HDFS cluster: defaultFS=%s, checking %s", default_fs, base_uri)

    for subdir in ("products", "orders"):
        dir_uri = f"{base_uri}/{subdir}"
        jpath = jvm.org.apache.hadoop.fs.Path(dir_uri)
        if not fs.exists(jpath):
            raise FileNotFoundError(f"Missing HDFS directory: {dir_uri}")
        files = [st for st in fs.listStatus(jpath) if st.isFile()]
        if not files:
            raise FileNotFoundError(f"No files inside HDFS directory: {dir_uri}")
        for st in files:
            logger.info("Found HDFS file: %s (%d bytes)", st.getPath().toString(), st.getLen())

    return base_uri


@task(name="3-read-raw-from-hdfs", cache_policy=NO_CACHE)
def read_raw_from_hdfs(spark: SparkSession, base_uri: str) -> tuple[DataFrame, DataFrame]:
    logger = get_run_logger()

    products = (
        spark.read.option("header", True)
        .schema("product_id INT, product_name STRING, category STRING, vat_rate INT")
        .csv(f"{base_uri}/products")
    )

    orders_schema = (
        "order_id BIGINT, event_ts STRING, product_id INT, "
        "city STRING, qty INT, unit_price DECIMAL(10,2), _corrupt STRING"
    )
    orders_raw = (
        spark.read.option("header", True)
        .schema(orders_schema)
        .option("columnNameOfCorruptRecord", "_corrupt")
        .csv(f"{base_uri}/orders")
    )
    orders_raw.cache()

    products_cnt = products.count()
    orders_total = orders_raw.count()
    corrupt_cnt = orders_raw.where("_corrupt IS NOT NULL").count()
    logger.info(
        "Read from HDFS complete: products=%d, orders_total=%d, corrupt_rows=%d",
        products_cnt, orders_total, corrupt_cnt,
    )
    return products, orders_raw


@task(name="4-transform-data", cache_policy=NO_CACHE)
def transform_data(products: DataFrame, orders_raw: DataFrame) -> DataFrame:
    logger = get_run_logger()

    orders_clean = (
        orders_raw
        .where("_corrupt IS NULL AND order_id IS NOT NULL AND qty > 0 AND unit_price IS NOT NULL")
        .withColumn("event_ts", F.to_timestamp("event_ts", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
        .withColumn("gross_line", (F.col("qty") * F.col("unit_price")).cast("decimal(12,2)"))
        .drop("_corrupt")
    )

    products_norm = products.withColumn("category", F.lower(F.trim(F.col("category"))))

    mart = (
        orders_clean.join(products_norm, on="product_id", how="inner")
        .withColumn(
            "vat_line",
            F.round(F.col("gross_line") * F.col("vat_rate") / F.lit(100), 2).cast("decimal(12,2)"),
        )
        .groupBy("dt", "category")
        .agg(
            F.count("*").alias("orders_cnt"),
            F.sum("qty").cast("bigint").alias("items_cnt"),
            F.sum("gross_line").cast("decimal(12,2)").alias("gross_revenue"),
            F.sum("vat_line").cast("decimal(12,2)").alias("vat_amount"),
        )
    )

    rows_cnt = mart.count()
    logger.info("Transformations complete: aggregated_rows=%d", rows_cnt)
    return mart


@task(name="5-save-as-hive-table", cache_policy=NO_CACHE)
def save_as_hive_table(
    spark: SparkSession,
    mart: DataFrame,
    db_name: str,
    table_name: str,
) -> dict[str, object]:
    logger = get_run_logger()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db_name}")

    (
        mart.write
        .mode("overwrite")
        .format("parquet")
        .partitionBy("dt")
        .saveAsTable(table_name)
    )

    partitions = sorted(r[0] for r in spark.sql(f"SHOW PARTITIONS {table_name}").collect())
    totals = (
        spark.table(table_name)
        .agg(
            F.count("*").alias("rows_cnt"),
            F.sum("orders_cnt").alias("orders_cnt"),
            F.sum("items_cnt").alias("items_cnt"),
            F.sum("gross_revenue").cast("decimal(12,2)").alias("gross_revenue"),
        )
        .collect()[0]
    )

    summary = {
        "table": table_name,
        "partitions": partitions,
        "rows_cnt": int(totals["rows_cnt"]),
        "orders_cnt": int(totals["orders_cnt"]),
        "items_cnt": int(totals["items_cnt"]),
        "gross_revenue": str(totals["gross_revenue"]),
    }
    logger.info("Saved partitioned Hive table: %s", summary)
    if summary["rows_cnt"] != 7 or Decimal(summary["gross_revenue"]) != Decimal("138100.00"):
        raise RuntimeError(f"Unexpected mart totals: {summary}")
    return summary


@flow(name="hw5-spark-yarn-etl", log_prints=True)
def hw5_spark_yarn_flow(raw_rel_path: str = RAW_REL_PATH) -> dict[str, object]:
    spark = start_spark_session()
    try:
        base_uri = connect_to_hdfs(spark, raw_rel_path)
        products, orders_raw = read_raw_from_hdfs(spark, base_uri)
        mart = transform_data(products, orders_raw)
        summary = save_as_hive_table(spark, mart, TARGET_DB, TARGET_TABLE)
        return summary
    finally:
        spark.stop()


if __name__ == "__main__":
    result = hw5_spark_yarn_flow()
    print("FLOW_SUMMARY:", result)
PY
```

Разбиваем поток на пять задач, чтобы в Web UI сразу видеть статус каждого этапа:

- `1-start-spark-on-yarn`: поднимает сессию Spark на YARN с поддержкой Hive и проверяет, что мастер действительно yarn, а не local
- `2-connect-to-hdfs`: подключается к кластерному HDFS и проверяет, что оба каталога с сырыми файлами на месте и не пустые
- `3-read-raw-from-hdfs`: читает оба CSV по заданным схемам и складывает битые строки заказов в отдельную колонку для подсчета
- `4-transform-data`: отбрасывает битые строки, приводит типы, джойнит заказы со справочником товаров, считает выручку и НДС и агрегирует витрину по дате и категории
- `5-save-as-hive-table`: создает базу при необходимости, сохраняет витрину в Hive в формате Parquet с партиционированием по дате и сверяет контрольные суммы

Для драйвера задаем Python из venv (PYSPARK_DRIVER_PYTHON), а для воркеров YARN оставляем системный python3 (PYSPARK_PYTHON) -- так не приходится ставить Prefect на остальные ноды кластера. Сырые заказы кэшируем через cache(), чтобы Spark распарсил все колонки до фильтрации по _corrupt и count(). У задач выставляем NO_CACHE, потому что Prefect 3 не сериализует SparkSession и DataFrame, а spark.stop() держим в finally, чтобы сразу освободить контейнеры YARN и память на edge перед проверкой в Beeline.

## Шаг 6. Запустить поток и проверить статус в Prefect и YARN — [hadoop@edge]

```bash
source ~/.profile
~/prefect-venv/bin/python ~/hw5-prefect/spark_etl_flow.py
```

-> подгружаем переменные окружения и запускаем скрипт потока из venv. по логам следим, что Spark стартует на мастере yarn с реальным application id, все пять задач завершаются как Completed, а в конце печатается строка FLOW_SUMMARY с итогами

```bash
~/prefect-venv/bin/prefect flow-run ls --flow-name hw5-spark-yarn-etl --limit 5
yarn application -list -appStates FINISHED | tail -n 5
```

-> проверяем историю запуска в обеих системах: CLI Prefect показывает прогон hw5-spark-yarn-etl в статусе COMPLETED, а YARN -- завершенное приложение типа SPARK в состоянии SUCCEEDED

## Шаг 7. Проверить партиции в HDFS — [hadoop@edge]

```bash
hdfs dfs -ls -R /user/hive/warehouse/hw5.db/category_daily_sales
```

-> смотрим каталог таблицы напрямую в HDFS: внутри /user/hive/warehouse/hw5.db/category_daily_sales лежат папки партиций dt=2026-11-01 и dt=2026-11-02 с файлами parquet и маркером _SUCCESS

## Шаг 8. Проверить таблицу через Hive (Beeline) — [hadoop@edge] → [Beeline]

```bash
beeline -u 'jdbc:hive2://team-17-en:5433/default' -n hadoop -p ''
```

После появления приглашения Beeline:

```sql
SHOW DATABASES;
SHOW TABLES IN hw5;
SHOW PARTITIONS hw5.category_daily_sales;
SELECT dt, category, orders_cnt, items_cnt, gross_revenue, vat_amount
FROM hw5.category_daily_sales
ORDER BY dt, gross_revenue DESC;
```

-> подключаемся к HiveServer2 через Beeline: за счет общего Metastore таблица hw5.category_daily_sales и обе ее партиции видны сразу. запрос с ORDER BY запускает задачу MapReduce поверх записанных Spark файлов parquet и выводит витрину

Тут же запускаем контрольную проверку выручки:

```sql
WITH expected AS (
  SELECT '2026-11-01' AS dt, 'electronics' AS category, CAST(85000.00 AS DECIMAL(12,2)) AS gross_revenue
  UNION ALL SELECT '2026-11-01', 'clothes',     CAST(12000.00 AS DECIMAL(12,2))
  UNION ALL SELECT '2026-11-01', 'books',       CAST(3600.00  AS DECIMAL(12,2))
  UNION ALL SELECT '2026-11-02', 'clothes',     CAST(24000.00 AS DECIMAL(12,2))
  UNION ALL SELECT '2026-11-02', 'electronics', CAST(7500.00  AS DECIMAL(12,2))
  UNION ALL SELECT '2026-11-02', 'groceries',   CAST(3600.00  AS DECIMAL(12,2))
  UNION ALL SELECT '2026-11-02', 'books',       CAST(2400.00  AS DECIMAL(12,2))
)
SELECT COALESCE(e.dt, a.dt) AS dt,
       COALESCE(e.category, a.category) AS category,
       e.gross_revenue AS expected_rev,
       a.gross_revenue AS actual_rev
FROM expected e
FULL OUTER JOIN hw5.category_daily_sales a
  ON e.dt = a.dt AND e.category = a.category
WHERE e.dt IS NULL OR a.dt IS NULL OR e.gross_revenue <> a.gross_revenue;
!quit
```

-> сверяем витрину с эталоном через FULL OUTER JOIN -- обычный INNER JOIN пропустил бы пропавшую партицию. ждем пустой ответ No rows selected, после чего выходим командой !quit

## Шаг 9. Открыть SSH-туннель и проверить веб-интерфейсы — [свой компьютер]

В отдельном терминале на своем компьютере открываем SSH-туннель:

**Локальный стенд Vagrant, из папки `hw1/lab` (PowerShell):**

```powershell
ssh -i keys\user_key -N -o ExitOnForwardFailure=yes `
  -L 127.0.0.1:4200:127.0.0.1:4200 `
  -L 127.0.0.1:8088:team-17-nn:8088 `
  -L 127.0.0.1:9870:team-17-nn:9870 `
  -L 127.0.0.1:19888:team-17-nn:19888 `
  -L 127.0.0.1:10002:127.0.0.1:10002 `
  team@10.17.0.10
```

**Выданный кластер -- Bash:**

```bash
ssh -i "<private_ssh>" -N -o ExitOnForwardFailure=yes \
  -L 127.0.0.1:4200:127.0.0.1:4200 \
  -L 127.0.0.1:8088:team-17-nn:8088 \
  -L 127.0.0.1:9870:team-17-nn:9870 \
  -L 127.0.0.1:19888:team-17-nn:19888 \
  -L 127.0.0.1:10002:127.0.0.1:10002 \
  team@178.236.27.243
```

-> прокидываем через edge порты веб-интерфейсов на локальный компьютер; флаг -N держит только проброс портов без открытия удаленного шелла

Пока окно с туннелем открыто, проверяем веб-интерфейсы в браузере:

- `http://127.0.0.1:4200` -- **Prefect UI**: в разделе **Runs** виден запуск `hw5-spark-yarn-etl` в статусе `Completed`, внутри открываются все 5 задач и их логи
- `http://127.0.0.1:8088/cluster` -- **YARN ResourceManager**: видны завершенное приложение `SPARK` от потока и `MAPREDUCE`-запросы из Beeline
- `http://127.0.0.1:9870` -- **HDFS NameNode**: состояние HDFS и каталог витрины
- `http://127.0.0.1:19888` -- **JobHistoryServer**: история отработавших задач MapReduce
- `http://127.0.0.1:10002` -- **HiveServer2 Web UI**: выполненные запросы из шага 8

После проверки останавливаем туннель в терминале через `Ctrl+C`.
