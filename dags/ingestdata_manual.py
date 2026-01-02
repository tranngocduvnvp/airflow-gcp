from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.operators.python import PythonOperator
import pandas as pd
import json
import chromadb
from chromadb.config import Settings
from chonkie import SemanticChunker
import re
import csv
import os
from typing import List, Dict, Any
from langchain.embeddings.base import Embeddings
import requests
import torch
from airflow.exceptions import AirflowException
from airflow.providers.google.cloud.sensors.gcs import GCSObjectsWithPrefixExistenceSensor
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule
from tasks import download_and_prepare_df, get_latest_manual_file, upsert_to_chromadb_server

default_args = {
    'owner': 'meme',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=1),
}


dag = DAG(
    'rag_ingest_manual_chromadb_server',
    default_args=default_args,
    description='Ingest JSON from GCS to ChromaDB server on GKE, then snapshot to GCS',
    # schedule_interval='@daily',
    start_date=datetime(2025, 12, 1),
    catchup=False,
    tags=['rag', 'ingest', 'chromadb', 'manual'],
)


prepare_task = PythonOperator(
    task_id='download_and_prepare_df',
    python_callable=download_and_prepare_df,
    provide_context=True,
    dag=dag,
)

upsert_task = PythonOperator(
    task_id='upsert_to_chromadb',
    python_callable=upsert_to_chromadb_server,
    provide_context=True,
    dag=dag,
)



# ================== SENSOR: SCAN FILE MANUAL UPLOAD ==================
manual_sensor = GCSObjectsWithPrefixExistenceSensor(
    task_id='wait_for_manual_upload',
    bucket='ingestdata-ragops',
    prefix='manual/manual_',  
    google_cloud_conn_id='google_cloud_default',
    poke_interval=10,        
    timeout=60*10,      
    mode='reschedule',
    trigger_rule=TriggerRule.NONE_FAILED_OR_SKIPPED,
    dag=dag,
)

get_latest_manual = PythonOperator(
    task_id='get_latest_manual',
    python_callable=get_latest_manual_file,
    provide_context = True,
    dag=dag,
)



# ================== TASK: COPY MANUAL FILE to output.json ==================
copy_manual_to_output = GCSToGCSOperator(
    task_id='copy_manual_to_output',
    source_bucket='ingestdata-ragops',
    source_object="{{ ti.xcom_pull(task_ids='get_latest_manual') }}",  
    destination_bucket='ingestdata-ragops',
    destination_object='output.json',
    gcp_conn_id='google_cloud_default',
    trigger_rule=TriggerRule.ALL_SUCCESS,
    dag=dag,
)

# ================== TASK ALERT EMAIL ==================
# send_success_email = EmailOperator(
#     task_id='send_success_email',
#     to='tranngocdu.hust@gmail.com',  # Có thể dùng {{ var.value.admin_email }}
#     subject='RAG Ingest Pipeline THÀNH CÔNG - {{ ds }}',
#     html_content="""
#     <h3>RAG Knowledge Base đã được cập nhật thành công!</h3>
#     <p><b>Thời gian:</b> {{ execution_date }}</p>
#     <p><b>Nguồn dữ liệu:</b> {{ ti.xcom_pull(key='source_type') or 'unknown' }}</p>
#     <p><b>File nguồn:</b> {{ ti.xcom_pull(key='source_file') or 'manual upload' }}</p>
#     <p><b>Số lượng vectors upsert:</b> {{ ti.xcom_pull(task_ids='upsert_to_chromadb', key='chromadb_upsert_count') }}</p>
#     <p>Kiểm tra ChromaDB tại: http://chromadb.access/docs</p>
#     """,
#     trigger_rule=TriggerRule.ALL_SUCCESS,
#     dag=dag,
# )




# manual workflow: sensor phát hiện file manual → copy sang output.json → process → upsert → alert
manual_sensor >> get_latest_manual >> copy_manual_to_output >> prepare_task >> upsert_task