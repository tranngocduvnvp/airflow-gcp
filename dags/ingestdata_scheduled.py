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
from tasks import download_and_prepare_df, get_latest_manual_file, upsert_to_chromadb_server, crawl_data_func


default_args = {
    'owner': 'meme',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=1),
}


dag = DAG(
    'rag_ingest_scheduled_chromadb_server',
    default_args=default_args,
    description='Ingest JSON from GCS to ChromaDB server on GKE, then snapshot to GCS',
    # schedule_interval='@weekly',
    start_date=datetime(2025, 12, 1),
    catchup=False,
    tags=['rag', 'ingest', 'chromadb', 'scheduled'],
)


# crawl_task = PythonOperator(
#     task_id='crawl_data',
#     python_callable=crawl_data_func,
#     provide_context=True,
#     dag=dag,
# )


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





# ================== TASK ALERT EMAIL  ==================
# send_success_email = EmailOperator(
#     task_id='send_success_email',
#     to='tranngocdu.hust@gmail.com',  # Có thể dùng {{ var.value.admin_email }}
#     subject='RAG Ingest Pipeline THÀNH CÔNG - {{ ds }}',
#     html_content="""
#     <h3>RAG Knowledge Base đã được cập nhật thành công!</h3>
#     <p>Kiểm tra ChromaDB tại: http://chromadb.access/docs</p>
#     """,
#     trigger_rule=TriggerRule.ALL_SUCCESS,
#     dag=dag,
# )

# send_success_email



# Luồng tự động: crawl → upload → process → upsert → alert
prepare_task >> upsert_task 
