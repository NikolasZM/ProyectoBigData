import io
import json
import os
import boto3
import pandas as pd
import streamlit as st

BUCKET = os.environ.get("PROJECT_BUCKET", "pf-bd")
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")

st.set_page_config(page_title="Smart Hotel IoT - Streaming & Batch", layout="wide")
st.title("Smart Hotel IoT — Monitoreo en Tiempo Real y Reporte Batch")


@st.cache_resource
def get_s3_client():
    return boto3.client("s3", region_name=AWS_REGION)


def read_json_prefix(s3_client, bucket: str, prefix: str) -> list[dict]:
    rows = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/") or "_SUCCESS" in key or ".crc" in key:
                continue
            body = (
                s3_client.get_object(Bucket=bucket, Key=key)["Body"]
                .read()
                .decode("utf-8", errors="ignore")
            )
            for line in body.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                    if isinstance(item, dict) and {
                        "fecha_hora",
                        "room_id",
                        "tipo_anomalia",
                        "valor",
                    }.issubset(item.keys()):
                        rows.append(item)
                except json.JSONDecodeError:
                    continue
    return rows


def read_batch_csv(s3_client, bucket: str, prefix: str) -> pd.DataFrame:
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".csv"):
                raw_bytes = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
                return pd.read_csv(io.BytesIO(raw_bytes))
    return pd.DataFrame()


s3 = get_s3_client()

if st.button("Actualizar datos"):
    st.cache_data.clear()
    st.rerun()

tab_streaming, tab_batch = st.tabs(
    ["Anomalías en Tiempo Real (Flink + Spark)", "Reporte Histórico Batch"]
)

with tab_streaming:
    flink_rows = read_json_prefix(s3, BUCKET, "alerts_flink/")
    spark_rows = read_json_prefix(s3, BUCKET, "alerts_spark/")
    all_rows = flink_rows + spark_rows

    if not all_rows:
        st.info(
            f"Aún no hay alertas registradas en s3://{BUCKET}/alerts_flink/ ni en s3://{BUCKET}/alerts_spark/."
        )
    else:
        df_alerts = pd.DataFrame(all_rows)
        df_alerts["valor"] = pd.to_numeric(df_alerts["valor"], errors="coerce").round(2)
        df_alerts = df_alerts.rename(
            columns={
                "fecha_hora": "Fecha y Hora",
                "room_id": "Room ID",
                "tipo_anomalia": "Tipo de Anomalía",
                "valor": "Valor",
            }
        )[["Fecha y Hora", "Room ID", "Tipo de Anomalía", "Valor"]]
        df_alerts = df_alerts.sort_values(by="Fecha y Hora", ascending=False).reset_index(
            drop=True
        )

        c1, c2, c3 = st.columns(3)
        c1.metric("Total Alertas", len(df_alerts))
        c2.metric("Alertas Flink", len(flink_rows))
        c3.metric("Alertas Ruido Spark", len(spark_rows))

        st.dataframe(df_alerts, use_container_width=True)

with tab_batch:
    df_batch = read_batch_csv(s3, BUCKET, "batch_report/")
    if df_batch.empty:
        st.info(f"Aún no se ha generado el reporte batch en s3://{BUCKET}/batch_report/.")
    else:
        st.dataframe(df_batch, use_container_width=True)
