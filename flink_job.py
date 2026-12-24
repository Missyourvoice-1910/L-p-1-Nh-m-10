"""Apache Flink (PyFlink 2.3.1): gom cửa sổ TUMBLE 1s / 10s / 1m từ stock-ticks -> stock-agg."""
import sys

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common import Configuration
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

from config import FLINK_KAFKA_JAR_PATH, KAFKA_BOOTSTRAP, TOPIC_AGG, TOPIC_TICKS


def main():
    if not FLINK_KAFKA_JAR_PATH.exists():
        print(
            f"[ERROR] Không tìm thấy Kafka Connector JAR tại: {FLINK_KAFKA_JAR_PATH}\n"
            "Hãy chạy 'bash setup.sh' hoặc tải file JAR theo hướng dẫn trong README.md."
        )
        sys.exit(1)

    jar_uri = FLINK_KAFKA_JAR_PATH.resolve().as_uri()
    print(f"Đang nạp JAR: {jar_uri}")
    print(f"Redpanda: {KAFKA_BOOTSTRAP} | {TOPIC_TICKS} -> {TOPIC_AGG}")

    config = Configuration()
    config.set_string("rest.port", "8081")
    config.set_string("rest.bind-address", "0.0.0.0")

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.add_jars(jar_uri)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    t_env.execute_sql(f"""
        CREATE TABLE stock_ticks (
            symbol STRING,
            price DOUBLE,
            volume BIGINT,
            source STRING,
            market_bar_time STRING,
            event_time STRING,
            proc_time AS PROCTIME()
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{TOPIC_TICKS}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
            'properties.group.id' = 'flink-vn-stock-group-v2',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE stock_agg (
            symbol STRING,
            window_size STRING,
            window_end STRING,
            open_price DOUBLE,
            high_price DOUBLE,
            low_price DOUBLE,
            close_price DOUBLE,
            volume_sum BIGINT,
            change_pct DOUBLE,
            ticks BIGINT
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{TOPIC_AGG}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
            'format' = 'json'
        )
    """)

    statement_set = t_env.create_statement_set()
    windows = [
        ("1s", "INTERVAL '1' SECOND"),
        ("10s", "INTERVAL '10' SECOND"),
        ("1m", "INTERVAL '1' MINUTE"),
    ]

    for label, interval_sql in windows:
        statement_set.add_insert_sql(f"""
            INSERT INTO stock_agg
            SELECT
                symbol,
                '{label}' AS window_size,
                DATE_FORMAT(window_end, 'yyyy-MM-dd HH:mm:ss') AS window_end,
                FIRST_VALUE(price) AS open_price,
                MAX(price) AS high_price,
                MIN(price) AS low_price,
                LAST_VALUE(price) AS close_price,
                SUM(volume) AS volume_sum,
                CASE
                    WHEN FIRST_VALUE(price) > 0
                    THEN ((LAST_VALUE(price) - FIRST_VALUE(price)) / FIRST_VALUE(price)) * 100.0
                    ELSE 0.0
                END AS change_pct,
                COUNT(*) AS ticks
            FROM TABLE(
                TUMBLE(TABLE stock_ticks, DESCRIPTOR(proc_time), {interval_sql})
            )
            GROUP BY symbol, window_start, window_end
        """)

    print("Apache Flink job đang chạy (cửa sổ 1s / 10s / 1m)... Nhấn Ctrl+C để dừng.")
    statement_set.execute().wait()


if __name__ == "__main__":
    main()
