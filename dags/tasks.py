from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.hooks.gcs import GCSHook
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

def save_chunks_to_csv(chunks, filename="chunks.csv"):
    # Extract all keys automatically
    keys = set()
    for c in chunks:
        keys.update(c.keys())
    keys = list(keys)

    with open(filename, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=keys)
        writer.writeheader()
        writer.writerows(chunks)

def get_price(html):
    match = re.search(r'<bdi>(.*?)<span', html)
    if match:
        price_number = match.group(1).strip()
        # print(price_number)
        return price_number


class DataNotFoundError(Exception):
    def __init__(self):
        super().__init__(f"Please make sure you have valid CSV file")

def csv_exists(file_name: str) -> bool:
    """
    Check if a CSV file exists.

    Args:
        filename (str): Absolute path of the file (e.g., "C:/Users/products.csv")

    Returns:
        bool: True if file exists, False otherwise
    """
    if not file_name.endswith(".csv"):
        raise ValueError("Filename must end with .csv")
    
    return os.path.isfile(file_name)


def load_csv_to_chromadb(csv_path: str,  model_name: str = "Alibaba-NLP/gte-multilingual-base", emb=None):
    # Load CSV
    if csv_exists(file_name=csv_path):
        df = pd.read_csv(csv_path)
    else:
        raise DataNotFoundError

    if 'combined_infomation' in df.columns:
        df = df.drop(columns=['combined_information'])

    # df['combined_information'] = df.apply(lambda row: ', '.join(f"{col}: {row[col]}" for col in df.columns), axis=1)
    df['combined_information'] = df["text"] + ' ' + df["title"]
    if emb ==None:
        # Load sentence embedding model
        print(f"Load {model_name} to create database")
        model = SentenceTransformer(model_name, trust_remote_code=True, cache_folder="./checkpoint_model")
    else:
        model = emb

    # Generate embeddings from 'combined_information' column
    # df['embedding'] = df['combined_information'].apply(lambda x: model.encode(x).tolist()) 

    BATCH_SIZE = 2
    embeddings = []

    texts = df['combined_information'].tolist()

    for i in range(0, len(texts), BATCH_SIZE):
        batch = texts[i:i+BATCH_SIZE]
        emb = model.embed_documents(batch)   # encode nhiều text 1 lần
        # print(emb)
        embeddings.extend(emb)

    df['embedding'] = embeddings


    return df



class CustomSentenceTransformerEmbeddings(Embeddings):
    def __init__(self, base_url: str = "http://localhost:8000"):
        self.url = f"{base_url}/embeddings"  

    def encode(self, text: str):
        response = requests.post(self.url, json={"requests":[{"input": text, "normalize_embeddings": False}]})
        response.raise_for_status()
        return torch.tensor(response.json()[0]["embeddings"][0])

    def embed_documents(self, texts: List[str]) -> List[List[float]]:
        response = requests.post(self.url, json={"requests":[{"input": texts, "normalize_embeddings": True}]})
        response.raise_for_status()
        return response.json()[0]["embeddings"]

    def embed_query(self, text: str) -> List[float]:
        response = requests.post(self.url, json={"requests":[{"input": text, "normalize_embeddings": True}]})
        response.raise_for_status()
        return response.json()[0]["embeddings"][0]



def crawl_data_func(**kwargs):
    # crawl data
    pass
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    # upload file raw_data to gcs
    gcs_hook = GCSHook(gcp_conn_id='google_cloud_default')
    local_path = "./logs/raw_data.json"
    bucket_name = 'ingestdata-ragops'
    object_name = f"raw/crawled_{timestamp}.json"
    
    gcs_hook.upload(
        bucket_name=bucket_name,
        object_name=object_name,
        filename=local_path,
        mime_type='application/json'
    )

    final_object = 'output.json'
    gcs_hook.upload(bucket_name=bucket_name, object_name=final_object, filename=local_path)

    return "successfully"

def download_and_prepare_df(**kwargs):
    ti = kwargs['ti']

    gcs_hook = GCSHook(gcp_conn_id='google_cloud_default')
    bucket = 'ingestdata-ragops'
    object_name = 'output.json'  # Có thể dynamic
    local_path = './logs/input.json'
    local_parquet_path = './logs/emb.parquet'

    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_object_name = f"processed/embeddings_df_{timestamp}.parquet"

    # gcs_hook.download(bucket=bucket, object=object_name, filename=local_path)
    gcs_hook.download(bucket_name=bucket, object_name=object_name, filename=local_path)
    
    splitter = SemanticChunker(
        chunk_size=800,       
        overlap_size=100,    
        use_sections=True     
    )
    
    # Load JSON to df 
    with open(local_path, 'r') as f:
        data = json.load(f)
    

    chunks = []

    for item in data:
        text = item["content"]

        docs = splitter.chunk(text)

        for i, doc in enumerate(docs):
            chunks.append({
                "id": f"{item['title']}-{i}",
                "text": doc,
                "title": item["title"],
                # "metadata": {
                    "url": item["url"],
                    # "price": item["price"],
                    "price": get_price(item["price"]),
                    "image_urls": item["image_urls"],
                # }
            })
    

    save_chunks_to_csv(chunks[:20], "./logs/chunks_datab.csv")
    sentenceTransformerEmbedding = CustomSentenceTransformerEmbeddings(base_url="http://embedding.ragops.com")

    df_emb = load_csv_to_chromadb("./logs/chunks_datab.csv",emb=sentenceTransformerEmbedding)
    df_emb.to_parquet(local_parquet_path, index=False)
       
    print(f"Uploading df_emb to gs://{bucket}/{output_object_name}")
    gcs_hook.upload(
        bucket_name=bucket,
        object_name=output_object_name,
        filename=local_parquet_path,
        mime_type='application/octet-stream'
    )
    print(f"Upload successful! Link: gs://{bucket}/{output_object_name}")

    ti.xcom_push(key='df_emb_gcs_path', value=f"gs://{bucket}/{output_object_name}")
    ti.xcom_push(key='df_emb_row_count', value=len(df_emb))
    ti.xcom_push(key='local_parquet_path', value=local_parquet_path)

    ti.xcom_push(key='df_emb_sample', value=df_emb.head().to_json(orient='records'))

    return f"Success: df_emb uploaded to {object_name}"

def upsert_batch_to_chromadb_server(df_emb, collection, batch_size=200):
    total = len(df_emb)
    for start in range(0, total, batch_size):
        end = min(start + batch_size, total)
        batch_df = df_emb.iloc[start:end]
        
        collection.add(
            ids=batch_df['id'].astype(str).tolist(),
            documents=batch_df['combined_information'].tolist(),
            embeddings=batch_df['embedding'].tolist(),
            metadatas=[
                {
                    "title": row['title'],
                    "price": row['price'],
                    "image_urls": row['image_urls'],
                    "url": row['url'],  
                }
                for _, row in batch_df.iterrows()
            ]
        )
        print(f"Added batch {start}-{end} / {total}")


def upsert_to_chromadb_server(**kwargs):

    # local_parquet_path = './logs/emb.parquet'
    collection_name = "rag_collection"

    ti = kwargs['ti']
    gcs_path = ti.xcom_pull(key='df_emb_gcs_path')
    
    # gcs_path = "gs://ingestdata-ragops/processed/embeddings_df_20260102_063637.parquet"

    if not gcs_path:
        raise AirflowException("The key 'df_emb_gcs_path' was not found from the previous task. The download_and_prepare_df task may have failed.")
    
    
    if not gcs_path.startswith("gs://"):
        raise AirflowException(f"Invalid GCS path: {gcs_path}")
    
    path_parts = gcs_path.replace("gs://", "").split("/", 1)
    bucket_name = path_parts[0]
    object_name = path_parts[1] if len(path_parts) > 1 else ""

    gcs_hook = GCSHook(gcp_conn_id='google_cloud_default')
    local_parquet_path = '/tmp/df_emb.parquet'  

    gcs_hook.download(
        bucket_name=bucket_name,
        object_name=object_name,
        filename=local_parquet_path
    )

    df_emb = pd.read_parquet(local_parquet_path)
    print(f"Loaded df_emb with {len(df_emb)} record")


    required_cols = ['id', 'combined_information', 'embedding']
    missing_cols = [col for col in required_cols if col not in df_emb.columns]
    if missing_cols:
        raise AirflowException(f"df_emb is missing the necessary columns: {missing_cols}")
    
    # Connect to ChromaDB server on GKE (HTTP mode)
    client = chromadb.HttpClient(
        host='chromadb.access',  
        port=80,
        settings=Settings(allow_reset=False, anonymized_telemetry=False)
    )

    collection = client.get_or_create_collection(name=collection_name)
    

    upsert_batch_to_chromadb_server(df_emb, collection, batch_size=50)

    ti.xcom_push(key='chromadb_upsert_count', value=len(df_emb))
    ti.xcom_push(key='chromadb_collection', value=collection_name)
    ti.xcom_push(key='chromadb_upsert_time', value=datetime.now().isoformat())

def get_latest_manual_file(**kwargs):
    ti = kwargs["ti"]
    files = ti.xcom_pull(
        task_ids='wait_for_manual_upload'
    )

    if not files:
        raise ValueError("No manual files found")

    latest_file = sorted(files)[-1]
    return latest_file





