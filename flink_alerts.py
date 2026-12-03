import os
from pyflink.table import EnvironmentSettings, TableEnvironment

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "172.31.16.233:9092")
JAR_PATH = "file:///home/hadoop/flink-jars/flink-sql-connector-kafka-3.3.0-1.20.jar"
OUT_DIR = "/home/hadoop/flink_out"

os.makedirs(OUT_DIR, exist_ok=True)

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
t_env.get_config().set("pipeline.jars", JAR_PATH)
t_env.get_config().set("parallelism.default", "1")
t_env.get_config().set("execution.checkpointing.interval", "5s")

create_kafka_sql = """
CREATE TABLE kafka_sensors (
    `room_id` STRING,
    `timestamp` STRING,
    `temperature_c` DOUBLE,
    `noise_db` DOUBLE,
    `power_kwh` DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'iot-sensors',
    'properties.bootstrap.servers' = '__KAFKA__',
    'properties.group.id' = 'flink-temp-energy-group',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
""".replace("__KAFKA__", KAFKA)

create_sink_sql = """
CREATE TABLE local_alerts (
    `fecha_hora` STRING,
    `room_id` STRING,
    `tipo_anomalia` STRING,
    `valor` DOUBLE
) WITH (
    'connector' = 'filesystem',
    'path' = 'file://__OUT_DIR__',
    'format' = 'json',
    'sink.rolling-policy.rollover-interval' = '5s',
    'sink.rolling-policy.check-interval' = '5s'
)
""".replace("__OUT_DIR__", OUT_DIR)

t_env.execute_sql(create_kafka_sql)
t_env.execute_sql(create_sink_sql)

stmt = t_env.create_statement_set()
stmt.add_insert_sql("""
INSERT INTO local_alerts
SELECT
    `timestamp` AS `fecha_hora`,
    `room_id`,
    'Temperatura (Flink)' AS `tipo_anomalia`,
    ROUND(`temperature_c`, 2) AS `valor`
FROM kafka_sensors
WHERE `temperature_c` > 28.0
""")

stmt.add_insert_sql("""
INSERT INTO local_alerts
SELECT
    `timestamp` AS `fecha_hora`,
    `room_id`,
    'Energía (Flink)' AS `tipo_anomalia`,
    ROUND(`power_kwh`, 2) AS `valor`
FROM kafka_sensors
WHERE `power_kwh` > 4.5
""")

print("Ejecutando PyFlink...")
stmt.execute().wait()
