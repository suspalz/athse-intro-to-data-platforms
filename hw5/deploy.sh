#!/bin/bash
# HW5: оркестрация обработки данных в Apache Spark через Prefect (team-17) по шагам из INSTRUCTION.md
# Установка Prefect 3 в ~/prefect-venv на team-17-en с подключением кластерного PySpark 3.5.9,
# запуск локального сервера Prefect (127.0.0.1:4200), загрузка CSV в HDFS (/hw5/raw),
# прогон потока из 5 задач (Spark на YARN -> HDFS -> чтение CSV -> трансформации -> таблица Hive),
# проверка партиций в HDFS, чтение и сверка витрины hw5.category_daily_sales через Beeline и Web UI.
#
# запуск: на edge (team-17-en) под пользователем team
#     bash deploy.sh
# скрипт можно запускать повторно: работающие демоны HDFS/YARN/Hive/Prefect не перезапускаются,
# уже установленный ~/prefect-venv переиспользуется, профиль Prefect бэкапится, данные в HDFS
# и таблица hw5.category_daily_sales перезаписываются через -f / overwrite без накопления дублей.

# e - останавливаемся при ошибке, u - неизвестная переменная тоже ошибка,
# pipefail - ошибка в середине трубы | тоже считается; E - сохраняем обработчик ERR.
set -Eeuo pipefail
[[ $# == 0 ]] || { echo "Запуск: bash deploy.sh (без аргументов)"; exit 2; }
[[ $(id -un) == team && $(hostname -s) == team-17-en ]] || {
  echo "Скрипт запускается на team-17-en под пользователем team."; exit 1;
}
sudo -n true || { echo "Нужен sudo без запроса пароля: перед запуском выполнить sudo -v."; exit 1; }
sudo -n -u hadoop true || { echo "Нет прав sudo для перехода в пользователя hadoop."; exit 1; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p "$HOME/hw5-deploy-logs"
LOG="$HOME/hw5-deploy-logs/$(date +%Y%m%d-%H%M%S)-$$.log"
exec > >(tee -a "$LOG") 2>&1
echo "Лог: $LOG (скрипт: $SCRIPT_DIR/deploy.sh)"

STEP="подготовка"
step() { STEP=$1; printf '\n========== %s ==========\n' "$STEP"; }
trap 'rc=$?; echo "ОШИБКА на этапе: $STEP (строка $LINENO). Лог: $LOG"; exit "$rc"' ERR

step "Шаг 1 (часть team). Поставить python3-venv и проверить PostgreSQL [team@edge]"
# ---------------------------------------------------------------------------
# ставим python3-venv под team, так как у hadoop нет sudo; в Ubuntu 24.04 pip не дает ставить пакеты глобально, поэтому для Prefect делаем отдельный venv
if ! dpkg-query -W -f='${Status}\n' python3-venv 2>/dev/null | grep -qx 'install ok installed' || \
   ! command -v tmux >/dev/null 2>&1 || ! command -v curl >/dev/null 2>&1; then
  sudo apt-get update
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y python3-venv tmux curl
fi

TEAM_SSH=(-o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new
          -o ServerAliveInterval=10 -o ServerAliveCountMax=3)
if [[ -f "$HOME/.ssh/team_internal" ]]; then
  TEAM_SSH=(-i "$HOME/.ssh/team_internal" "${TEAM_SSH[@]}")
fi

# Убеждаемся, что PostgreSQL 16 с БД metastore на team-17-01 запущен перед проверкой Metastore.
ssh "${TEAM_SSH[@]}" team@team-17-01 bash -s <<'CHECK_PG_01'
{
set -euo pipefail
pg_lsclusters | awk '$1 == "16" && $2 == "main" && $4 == "online" {found=1} END {exit !found}' || {
  sudo systemctl start postgresql@16-main
  pg_lsclusters
}
pg_lsclusters | awk '$1 == "16" && $2 == "main" && $4 == "online" {found=1} END {exit !found}'
} </dev/null
CHECK_PG_01

# переходим под пользователя hadoop -- дальше вся работа с кластером и Prefect идет под ним
sudo -n -i -u hadoop bash -s <<'HADOOP_PREFECT_STEPS'
{
set -Eeuo pipefail

STEP="Шаг 1"
step() { STEP=$1; printf '\n========== %s ==========\n' "$STEP"; }
trap 'rc=$?; echo "ОШИБКА внутри блока hadoop на этапе: $STEP (строка $LINENO)"; exit "$rc"' ERR

HD=/home/hadoop/hadoop-3.4.0
HV=/home/hadoop/apache-hive-4.0.0-alpha-2-bin
SP=/home/hadoop/spark-3.5.9-bin-hadoop3
VENV="$HOME/prefect-venv"
NODES=(team-17-nn team-17-00 team-17-01)
S=(-o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new
   -o ServerAliveInterval=10 -o ServerAliveCountMax=3)

step "Шаг 1. Поставить python3-venv и проверить кластер [hadoop@edge]"
# ---------------------------------------------------------------------------
# проверяем базу из ДЗ1-ДЗ4: Java 11, Python 3.12 и Spark 3.5.9, Safe mode is OFF, все 3 NodeManager в статусе RUNNING, архив spark-3.5.9-jars.zip в HDFS и открытые порты Hive 9083 и 5433. Если чего-то не хватает или сервисы не отвечают -- смотрим прошлые ДЗ или запускаем демоны ниже
set +u
source "$HOME/.profile"
set -u
hostname
java -version
python3 --version
[[ -x "$SP/bin/spark-submit" && -f "$SP/conf/spark-defaults.conf" ]] || {
  echo "ОШИБКА: не найден Spark 3.5.9 в $SP (сначала должно быть выполнено ДЗ4)."; exit 1;
}
SPARK_VER=$("$SP/bin/spark-submit" --version </dev/null 2>&1)
echo "$SPARK_VER"
grep -Fq 'version 3.5.9' <<< "$SPARK_VER" || { echo "ОШИБКА: не подтверждена версия Spark 3.5.9."; exit 1; }
[[ -f "$HV/conf/hive-site.xml" ]] || {
  echo "ОШИБКА: не найден $HV/conf/hive-site.xml (сначала должно быть выполнено ДЗ3)."; exit 1;
}
ssh -n "${S[@]}" team-17-nn 'test -s /home/hadoop/hadoop_data/dfs/name/current/VERSION'

# При повторном запуске поднимаем только отсутствующие службы, не трогая живые PID.
for h in "${NODES[@]}"; do
  P=$(ssh -n "${S[@]}" "$h" /usr/bin/jps)
  if [[ $h == team-17-nn ]]; then
    grep -q ' NameNode$' <<< "$P" || ssh -n "${S[@]}" "$h" "$HD/bin/hdfs --daemon start namenode"
    grep -q ' SecondaryNameNode$' <<< "$P" || ssh -n "${S[@]}" "$h" "$HD/bin/hdfs --daemon start secondarynamenode"
    grep -q ' ResourceManager$' <<< "$P" || ssh -n "${S[@]}" "$h" ". ~/.profile && '$HD/bin/yarn' --daemon start resourcemanager"
  fi
  grep -q ' DataNode$' <<< "$P" || ssh -n "${S[@]}" "$h" "$HD/bin/hdfs --daemon start datanode"
  grep -q ' NodeManager$' <<< "$P" || ssh -n "${S[@]}" "$h" ". ~/.profile && '$HD/bin/yarn' --daemon start nodemanager"
done

P_NN=$(ssh -n "${S[@]}" team-17-nn /usr/bin/jps)
grep -q ' JobHistoryServer$' <<< "$P_NN" || ssh -n "${S[@]}" team-17-nn ". ~/.profile && '$HD/bin/mapred' --daemon start historyserver"

EXPECTED=$(printf '%s\n' "${NODES[@]}" | sort)
R="" SM="" YN="" RUNNING=""
for i in $(seq 1 24); do
  if R=$(timeout 30 "$HD/bin/hdfs" dfsadmin -report </dev/null 2>/dev/null) &&
     SM=$(timeout 30 "$HD/bin/hdfs" dfsadmin -safemode get </dev/null 2>/dev/null) &&
     YN=$(timeout 30 "$HD/bin/yarn" node -list -all </dev/null 2>/dev/null); then
    RUNNING=$(awk '$2 == "RUNNING" {sub(/:.*/, "", $1); print $1}' <<< "$YN" | sort)
    if grep -q 'Live datanodes (3)' <<< "$R" &&
       grep -q 'Safe mode is OFF' <<< "$SM" &&
       [[ "$RUNNING" == "$EXPECTED" ]]; then
      break
    fi
  fi
  echo "Ожидание готовности HDFS и YARN, попытка $i/24..."
  sleep 5
done

echo "$R" | grep -E 'Live datanodes|^Name:' || true
echo "$SM"
echo "$YN"
grep -q 'Live datanodes (3)' <<< "$R" || { echo "ОШИБКА: нет 3 живых DataNode."; exit 1; }
grep -q 'Safe mode is OFF' <<< "$SM" || { echo "ОШИБКА: Safe mode не выключился."; exit 1; }
[[ "$RUNNING" == "$EXPECTED" ]] || { echo "ОШИБКА: не все 3 NodeManager в статусе RUNNING."; exit 1; }

"$HD/bin/hdfs" dfs -ls -h /apps/spark/spark-3.5.9-jars.zip </dev/null

# ждем, пока откроются порты 9083 для Metastore и 5433 для HiveServer2; при необходимости повторяем проверку safemode и YARN из блока выше
mkdir -p "$HOME/hive-logs"
if ! ss -ltn 'sport = :9083' | grep -q ':9083'; then
  tmux kill-session -t hive-metastore 2>/dev/null || true
  pkill -u hadoop -f '[o]rg\.apache\.hadoop\.hive\.metastore\.HiveMetaStore' 2>/dev/null || true
  for i in $(seq 1 15); do
    pgrep -u hadoop -f '[o]rg\.apache\.hadoop\.hive\.metastore\.HiveMetaStore' >/dev/null 2>&1 || break
    sleep 1
  done
  tmux new -d -s hive-metastore '. ~/.profile && hive --service metastore -p 9083 >> ~/hive-logs/metastore.log 2>&1'
  for i in $(seq 1 45); do
    ss -ltn 'sport = :9083' | grep -q ':9083' && break
    sleep 2
  done
fi
ss -ltn 'sport = :9083' | grep -q ':9083' || {
  echo "ОШИБКА: Hive Metastore не открыл порт 9083. Хвост лога:"
  tail -n 60 "$HOME/hive-logs/metastore.log" || true
  exit 1
}

if ! ss -ltn 'sport = :5433' | grep -q ':5433' || ! ss -ltn 'sport = :10002' | grep -q ':10002'; then
  tmux kill-session -t hive-server2 2>/dev/null || true
  pkill -u hadoop -f '[o]rg\.apache\.hive\.service\.server\.HiveServer2' 2>/dev/null || true
  for i in $(seq 1 15); do
    pgrep -u hadoop -f '[o]rg\.apache\.hive\.service\.server\.HiveServer2' >/dev/null 2>&1 || break
    sleep 1
  done
  tmux new -d -s hive-server2 '. ~/.profile && hive --service hiveserver2 >> ~/hive-logs/hiveserver2.log 2>&1'
  for i in $(seq 1 60); do
    if ss -ltn 'sport = :5433' | grep -q ':5433' && ss -ltn 'sport = :10002' | grep -q ':10002'; then
      break
    fi
    sleep 2
  done
fi
ss -ltn | grep -E ':(9083|5433|10002)\b' || true
if ! ss -ltn 'sport = :5433' | grep -q ':5433' || ! ss -ltn 'sport = :10002' | grep -q ':10002'; then
  echo "ОШИБКА: HiveServer2 не открыл порты 5433 и 10002. Хвост лога:"
  tail -n 80 "$HOME/hive-logs/hiveserver2.log" || true
  exit 1
fi


step "Шаг 2. Создать venv и поставить Prefect 3 [hadoop@edge]"
# ---------------------------------------------------------------------------
# создаем виртуальное окружение ~/prefect-venv, обновляем pip, ставим setuptools и Prefect 3
if [[ ! -x "$VENV/bin/python" || ! -x "$VENV/bin/pip" ]]; then
  python3 -m venv "$VENV"
fi
if [[ ! -x "$VENV/bin/prefect" ]] || \
   ! "$VENV/bin/python" -c "import prefect, setuptools; assert prefect.__version__.startswith('3.')" </dev/null >/dev/null 2>&1; then
  "$VENV/bin/pip" install --upgrade pip setuptools </dev/null
  "$VENV/bin/pip" install "prefect>=3,<4" </dev/null
fi

# подключаем в venv кластерный PySpark из SPARK_HOME через spark_home.pth, а не ставим второй pyspark из PyPI -- так версия точно совпадает со Spark 3.5.9
SITE_PACKAGES=$("$VENV/bin/python" -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])' </dev/null)
shopt -s nullglob
PY4J_CANDIDATES=("$SPARK_HOME"/python/lib/py4j-*-src.zip)
shopt -u nullglob
(( ${#PY4J_CANDIDATES[@]} >= 1 )) || {
  echo "ОШИБКА: не найден py4j-*-src.zip в $SPARK_HOME/python/lib"; exit 1;
}
PY4J_ZIP="${PY4J_CANDIDATES[0]}"
printf '%s\n%s\n' "$SPARK_HOME/python" "$PY4J_ZIP" > "$SITE_PACKAGES/spark_home.pth"
cat "$SITE_PACKAGES/spark_home.pth"

IMPORT_CHECK=$("$VENV/bin/python" -c "import prefect, pyspark; print('Prefect:', prefect.__version__, '| PySpark:', pyspark.__version__)" </dev/null)
echo "$IMPORT_CHECK"
grep -Fq 'Prefect: 3.' <<< "$IMPORT_CHECK" || { echo "ОШИБКА: не подтверждена версия Prefect 3.x."; exit 1; }
grep -Fq 'PySpark: 3.5.9' <<< "$IMPORT_CHECK" || { echo "ОШИБКА: не подтверждена версия PySpark 3.5.9."; exit 1; }
"$VENV/bin/prefect" version </dev/null


step "Шаг 3. Настроить и запустить сервер Prefect [hadoop@edge]"
# ---------------------------------------------------------------------------
if [[ -f "$HOME/.prefect/profiles.toml" ]]; then
  PREFECT_CFG_BACKUP="$HOME/prefect-config-before-hw5-$(date +%Y%m%d-%H%M%S)-$$"
  mkdir -p "$PREFECT_CFG_BACKUP"
  cp -a "$HOME/.prefect/profiles.toml" "$PREFECT_CFG_BACKUP/"
  echo "Бэкап прежнего профиля Prefect: $PREFECT_CFG_BACKUP"
fi

# переключаем клиент на локальный сервер вместо встроенного временного и задаем таймауты БД и API с запасом, чтобы на одноядерной edge-ноде запросы не отваливались во время старта JVM у Spark
"$VENV/bin/prefect" config set PREFECT_API_URL="http://127.0.0.1:4200/api" </dev/null
"$VENV/bin/prefect" config set PREFECT_SERVER_DATABASE_TIMEOUT=60.0 </dev/null
"$VENV/bin/prefect" config set PREFECT_SERVER_DATABASE_CONNECTION_TIMEOUT=30.0 </dev/null
"$VENV/bin/prefect" config set PREFECT_API_REQUEST_TIMEOUT=60.0 </dev/null
"$VENV/bin/prefect" config view </dev/null

# запускаем сервер в фоновой сессии tmux и слушаем только локальный интерфейс -- наружу порт не светим, к Web UI подключаемся через SSH-туннель
mkdir -p "$HOME/prefect-logs"
if ! ss -ltn 'sport = :4200' | grep -q ':4200' || \
   ! curl --noproxy '*' -fsS --connect-timeout 5 --max-time 15 --retry 2 --retry-delay 2 http://127.0.0.1:4200/api/health 2>/dev/null | grep -qx 'true'; then
  tmux kill-session -t prefect-server 2>/dev/null || true
  pkill -u hadoop -f '[p]refect server start' 2>/dev/null || true
  for i in $(seq 1 15); do
    pgrep -u hadoop -f '[p]refect server start' >/dev/null 2>&1 || break
    sleep 1
  done
  tmux new -d -s prefect-server '. ~/.profile && ~/prefect-venv/bin/prefect server start --host 127.0.0.1 --port 4200 >> ~/prefect-logs/server.log 2>&1'
  for i in $(seq 1 45); do
    if ss -ltn 'sport = :4200' | grep -q ':4200' && \
       curl --noproxy '*' -fsS --connect-timeout 3 --max-time 10 http://127.0.0.1:4200/api/health 2>/dev/null | grep -qx 'true'; then
      break
    fi
    sleep 2
  done
fi
ss -ltn | grep -E ':4200\b' || true
PREFECT_HEALTH=$(curl --noproxy '*' -fsS --connect-timeout 5 --max-time 15 --retry 2 --retry-delay 2 http://127.0.0.1:4200/api/health || true)
echo "Prefect /api/health: $PREFECT_HEALTH"
[[ "$PREFECT_HEALTH" == "true" ]] || {
  echo "ОШИБКА: Prefect Server не ответил true на 127.0.0.1:4200/api/health. Хвост лога:"
  tail -n 80 "$HOME/prefect-logs/server.log" || true
  exit 1
}


step "Шаг 4. Подготовить данные и загрузить их в HDFS [hadoop@edge]"
# ---------------------------------------------------------------------------
mkdir -p "$HOME/hw5-data/products" "$HOME/hw5-data/orders"

cat > "$HOME/hw5-data/products/products.csv" <<'CSV_PRODUCTS'
product_id,product_name,category,vat_rate
501,Laptop_Pro,electronics,20
502,SQL_Handbook,books,10
503,Winter_Jacket,clothes,20
504,Coffee_Beans,groceries,10
505,Wireless_Mouse,electronics,20
CSV_PRODUCTS

cat > "$HOME/hw5-data/orders/orders_2026-11-01.csv" <<'CSV_ORDERS_1'
order_id,event_ts,product_id,city,qty,unit_price
3001,2026-11-01 09:15:00,501,Moscow,1,80000.00
3002,2026-11-01 11:40:00,505,Moscow,2,2500.00
3003,2026-11-01 14:10:00,502,Kazan,3,1200.00
corrupted_csv_line_without_delimiters
3004,2026-11-01 17:25:00,503,Saint-Petersburg,two,12000.00
3005,2026-11-01 19:05:00,503,Saint-Petersburg,1,12000.00
CSV_ORDERS_1

cat > "$HOME/hw5-data/orders/orders_2026-11-02.csv" <<'CSV_ORDERS_2'
order_id,event_ts,product_id,city,qty,unit_price
4001,2026-11-02 10:00:00,504,Moscow,4,900.00
4002,2026-11-02 12:30:00,502,Novosibirsk,2,1200.00
4003,2026-11-02 15:20:00,505,Kazan,3,2500.00
4004,2026-11-02 18:45:00,503,Moscow,2,12000.00
CSV_ORDERS_2

# флаг -f перезаписывает файлы при повторном запуске, поэтому каталог не приходится чистить вручную
hdfs dfs -mkdir -p /hw5/raw/products /hw5/raw/orders </dev/null
hdfs dfs -put -f "$HOME/hw5-data/products/products.csv" /hw5/raw/products/ </dev/null
hdfs dfs -put -f "$HOME"/hw5-data/orders/orders_*.csv /hw5/raw/orders/ </dev/null
HDFS_RAW=$(hdfs dfs -ls -R /hw5/raw </dev/null)
echo "$HDFS_RAW"
grep -Fq '/hw5/raw/products/products.csv' <<< "$HDFS_RAW" || { echo "ОШИБКА: нет products.csv в HDFS."; exit 1; }
grep -Fq '/hw5/raw/orders/orders_2026-11-01.csv' <<< "$HDFS_RAW" || { echo "ОШИБКА: нет orders_2026-11-01.csv в HDFS."; exit 1; }
grep -Fq '/hw5/raw/orders/orders_2026-11-02.csv' <<< "$HDFS_RAW" || { echo "ОШИБКА: нет orders_2026-11-02.csv в HDFS."; exit 1; }


step "Шаг 5. Написать поток Prefect [hadoop@edge]"
# ---------------------------------------------------------------------------
# Разбиваем поток на пять задач, чтобы в Web UI сразу видеть статус каждого этапа:
# - `1-start-spark-on-yarn`: поднимает сессию Spark на YARN с поддержкой Hive и проверяет, что мастер действительно yarn, а не local
# - `2-connect-to-hdfs`: подключается к кластерному HDFS и проверяет, что оба каталога с сырыми файлами на месте и не пустые
# - `3-read-raw-from-hdfs`: читает оба CSV по заданным схемам и складывает битые строки заказов в отдельную колонку для подсчета
# - `4-transform-data`: отбрасывает битые строки, приводит типы, джойнит заказы со справочником товаров, считает выручку и НДС и агрегирует витрину по дате и категории
# - `5-save-as-hive-table`: создает базу при необходимости, сохраняет витрину в Hive в формате Parquet с партиционированием по дате и сверяет контрольные суммы
mkdir -p "$HOME/hw5-prefect"
cat > "$HOME/hw5-prefect/spark_etl_flow.py" <<'PREFECT_FLOW'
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
PREFECT_FLOW


step "Шаг 6. Запустить поток и проверить статус в Prefect и YARN [hadoop@edge]"
# ---------------------------------------------------------------------------
# подгружаем переменные окружения и запускаем скрипт потока из venv. по логам следим, что Spark стартует на мастере yarn с реальным application id, все пять задач завершаются как Completed, а в конце печатается строка FLOW_SUMMARY с итогами
FLOW_LOG="$HOME/prefect-logs/flow-run-$(date +%Y%m%d-%H%M%S)-$$.log"
"$VENV/bin/python" "$HOME/hw5-prefect/spark_etl_flow.py" </dev/null 2>&1 | tee "$FLOW_LOG"
grep -Fq "FLOW_SUMMARY:" "$FLOW_LOG" || { echo "ОШИБКА: поток не вывел FLOW_SUMMARY."; exit 1; }
grep -Fq "'gross_revenue': '138100.00'" "$FLOW_LOG" || { echo "ОШИБКА: в FLOW_SUMMARY не совпала выручка 138100.00."; exit 1; }
grep -Fq "corrupt_rows=2" "$FLOW_LOG" || { echo "ОШИБКА: не подтвержден отлов 2 битых строк в логе потока."; exit 1; }

# проверяем историю запуска в обеих системах: CLI Prefect показывает прогон hw5-spark-yarn-etl в статусе COMPLETED, а YARN -- завершенное приложение типа SPARK в состоянии SUCCEEDED
PREFECT_RUNS=$(COLUMNS=160 "$VENV/bin/prefect" flow-run ls --flow-name hw5-spark-yarn-etl --limit 5 </dev/null 2>&1)
echo "$PREFECT_RUNS"
grep -Fq 'hw5-spark-yarn-etl' <<< "$PREFECT_RUNS" || { echo "ОШИБКА: поток hw5-spark-yarn-etl не найден в истории Prefect."; exit 1; }
grep -Fq 'COMPLETED' <<< "$PREFECT_RUNS" || { echo "ОШИБКА: нет завершенного прогона COMPLETED в Prefect."; exit 1; }

YARN_APPS=""
for i in $(seq 1 6); do
  YARN_APPS=$(yarn application -list -appStates FINISHED </dev/null 2>&1)
  if awk '$2 == "hw5-prefect-spark-yarn" && $3 == "SPARK" && $7 == "SUCCEEDED" {found=1} END {exit !found}' <<< "$YARN_APPS"; then
    break
  fi
  sleep 2
done
echo "$YARN_APPS" | tail -n 8
awk '$2 == "hw5-prefect-spark-yarn" && $3 == "SPARK" && $7 == "SUCCEEDED" {found=1} END {exit !found}' <<< "$YARN_APPS" || {
  echo "ОШИБКА: в истории YARN не найдено успешное SPARK-приложение hw5-prefect-spark-yarn."; exit 1;
}


step "Шаг 7. Проверить партиции в HDFS [hadoop@edge]"
# ---------------------------------------------------------------------------
# смотрим каталог таблицы напрямую в HDFS: внутри /user/hive/warehouse/hw5.db/category_daily_sales лежат папки партиций dt=2026-11-01 и dt=2026-11-02 с файлами parquet и маркером _SUCCESS
HDFS_TBL=$(hdfs dfs -ls -R /user/hive/warehouse/hw5.db/category_daily_sales </dev/null)
echo "$HDFS_TBL"
grep -Fq 'dt=2026-11-01/' <<< "$HDFS_TBL" || { echo "ОШИБКА: нет папки dt=2026-11-01 в HDFS."; exit 1; }
grep -Fq 'dt=2026-11-02/' <<< "$HDFS_TBL" || { echo "ОШИБКА: нет папки dt=2026-11-02 в HDFS."; exit 1; }
grep -Fq '.parquet' <<< "$HDFS_TBL" || { echo "ОШИБКА: не найдены Parquet-файлы в HDFS."; exit 1; }
grep -Fq '_SUCCESS' <<< "$HDFS_TBL" || { echo "ОШИБКА: нет маркера _SUCCESS в HDFS."; exit 1; }


step "Шаг 8. Проверить таблицу через Hive (Beeline) [hadoop@edge]"
# ---------------------------------------------------------------------------
# подключаемся к HiveServer2 через Beeline: за счет общего Metastore таблица hw5.category_daily_sales и обе ее партиции видны сразу. запрос с ORDER BY запускает задачу MapReduce поверх записанных Spark файлов parquet и выводит витрину
DBS=$(beeline --outputformat=tsv2 --silent=true -u 'jdbc:hive2://team-17-en:5433/default' -n hadoop -p '' \
  -e "SHOW DATABASES;" </dev/null)
TBLS=$(beeline --outputformat=tsv2 --silent=true -u 'jdbc:hive2://team-17-en:5433/default' -n hadoop -p '' \
  -e "SHOW TABLES IN hw5;" </dev/null)
PARTS=$(beeline --outputformat=tsv2 --silent=true -u 'jdbc:hive2://team-17-en:5433/default' -n hadoop -p '' \
  -e "SHOW PARTITIONS hw5.category_daily_sales;" </dev/null)
MART_MR=$(beeline --outputformat=tsv2 --silent=true -u 'jdbc:hive2://team-17-en:5433/default' -n hadoop -p '' \
  -e "SELECT dt, category, orders_cnt, items_cnt, gross_revenue, vat_amount FROM hw5.category_daily_sales ORDER BY dt, gross_revenue DESC;" </dev/null)

echo "--- SHOW DATABASES ---"
echo "$DBS"
echo "--- SHOW TABLES IN hw5 ---"
echo "$TBLS"
echo "--- SHOW PARTITIONS hw5.category_daily_sales ---"
echo "$PARTS"
echo "--- SELECT ... ORDER BY dt, gross_revenue DESC (MapReduce) ---"
echo "$MART_MR"

grep -qx 'hw5' <<< "$DBS" || { echo "ОШИБКА: база hw5 не видна в Beeline."; exit 1; }
grep -qx 'category_daily_sales' <<< "$TBLS" || { echo "ОШИБКА: таблица category_daily_sales не видна в Beeline."; exit 1; }
grep -qx 'dt=2026-11-01' <<< "$PARTS" || { echo "ОШИБКА: нет партиции dt=2026-11-01 в Beeline."; exit 1; }
grep -qx 'dt=2026-11-02' <<< "$PARTS" || { echo "ОШИБКА: нет партиции dt=2026-11-02 в Beeline."; exit 1; }
[[ $(grep -c '^dt=' <<< "$PARTS") -eq 2 ]] || { echo "ОШИБКА: неожиданное число партиций в Beeline."; exit 1; }
[[ $(grep -c '^2026-11-0[12]' <<< "$MART_MR") -eq 7 ]] || { echo "ОШИБКА: в витрине должно быть ровно 7 строк."; exit 1; }
grep -Fq $'2026-11-01\telectronics\t2\t3\t85000.00\t17000.00' <<< "$MART_MR" || {
  echo "ОШИБКА: не найдена ожидаемая строка 2026-11-01/electronics/85000.00 в выдаче Beeline."; exit 1;
}
grep -Fq $'2026-11-02\tbooks\t1\t2\t2400.00\t240.00' <<< "$MART_MR" || {
  echo "ОШИБКА: не найдена ожидаемая строка 2026-11-02/books/2400.00 в выдаче Beeline."; exit 1;
}

# сверяем витрину с эталоном через FULL OUTER JOIN -- обычный INNER JOIN пропустил бы пропавшую партицию. ждем пустой ответ No rows selected, после чего выходим командой !quit
cat > "$HOME/hw5-data/check_full_outer.sql" <<'SQL_CHECK'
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
SQL_CHECK

DIFF_OUT=$(beeline --outputformat=tsv2 --silent=true -u 'jdbc:hive2://team-17-en:5433/default' -n hadoop -p '' \
  -e "$(cat "$HOME/hw5-data/check_full_outer.sql")" </dev/null | tr -d '\r')
echo "--- FULL OUTER JOIN check ---"
echo "$DIFF_OUT"
grep -qx $'dt\tcategory\texpected_rev\tactual_rev' <<< "$DIFF_OUT" || {
  echo "ОШИБКА: запрос FULL OUTER JOIN не вернул заголовок таблицы."; exit 1;
}
DIFF_ROWS=$(awk '$0 != "" && $0 != "dt\tcategory\texpected_rev\tactual_rev"' <<< "$DIFF_OUT")
[[ -z "$DIFF_ROWS" ]] || {
  echo "ОШИБКА: обнаружены расхождения между эталоном и hw5.category_daily_sales:"
  echo "$DIFF_ROWS"
  exit 1
}
echo "OK FULL OUTER JOIN: 0 расхождений между эталоном и hw5.category_daily_sales."


step "Шаг 9. Проверить веб-интерфейсы и напомнить про SSH-туннель [hadoop@edge]"
# ---------------------------------------------------------------------------
# прокидываем через edge порты веб-интерфейсов на локальный компьютер; флаг -N держит только проброс портов без открытия удаленного шелла
fetch_ui() {
  curl --noproxy '*' -fsSL --connect-timeout 5 --max-time 15 --retry 3 --retry-connrefused --retry-delay 2 "$1"
}
PF_HEALTH=$(fetch_ui http://127.0.0.1:4200/api/health)
[[ "$PF_HEALTH" == "true" ]] || { echo "ОШИБКА: Prefect API :4200 не вернул true."; exit 1; }
PF_HTML=$(fetch_ui http://127.0.0.1:4200/)
grep -qi 'prefect' <<< "$PF_HTML" || { echo "ОШИБКА: Prefect UI :4200 не вернул страницу Prefect."; exit 1; }
RM_HTML=$(fetch_ui http://team-17-nn:8088/cluster)
grep -Fq 'All Applications' <<< "$RM_HTML" || { echo "ОШИБКА: YARN Web UI :8088 не вернул страницу кластера."; exit 1; }
NN_HTML=$(fetch_ui http://team-17-nn:9870/dfshealth.html)
grep -qi 'hadoop' <<< "$NN_HTML" || { echo "ОШИБКА: HDFS NameNode UI :9870 не ответил."; exit 1; }
JHS_HTML=$(fetch_ui http://team-17-nn:19888/jobhistory)
grep -qi 'JobHistory' <<< "$JHS_HTML" || { echo "ОШИБКА: JobHistoryServer UI :19888 не ответил."; exit 1; }
HS2_HTML=$(fetch_ui http://127.0.0.1:10002/)
grep -Fq 'HiveServer2' <<< "$HS2_HTML" || { echo "ОШИБКА: Web UI :10002 не вернул страницу HiveServer2."; exit 1; }
echo "OK Web UI: Prefect (:4200), YARN (:8088), NameNode (:9870), JobHistoryServer (:19888) и HiveServer2 (:10002) ответили HTTP 200."
} </dev/null
HADOOP_PREFECT_STEPS

echo
echo "Готово: Prefect 3 на team-17-en, поток hw5-spark-yarn-etl на Apache Spark 3.5.9 под YARN,"
echo "витрина hw5.category_daily_sales в HDFS/Hive и сверка FULL OUTER JOIN успешно проверены."
echo "SSH-туннель для Web UI запускается на своем компьютере по шагу 9 INSTRUCTION.md:"
echo "  стенд Vagrant:     ssh -i keys\\user_key -N -o ExitOnForwardFailure=yes -L 127.0.0.1:4200:127.0.0.1:4200 -L 127.0.0.1:8088:team-17-nn:8088 -L 127.0.0.1:9870:team-17-nn:9870 -L 127.0.0.1:19888:team-17-nn:19888 -L 127.0.0.1:10002:127.0.0.1:10002 team@10.17.0.10"
echo "  выданный кластер:  ssh -i \"<private_ssh>\" -N -o ExitOnForwardFailure=yes -L 127.0.0.1:4200:127.0.0.1:4200 -L 127.0.0.1:8088:team-17-nn:8088 -L 127.0.0.1:9870:team-17-nn:9870 -L 127.0.0.1:19888:team-17-nn:19888 -L 127.0.0.1:10002:127.0.0.1:10002 team@178.236.27.243"
echo "Лог сохранен: $LOG"
