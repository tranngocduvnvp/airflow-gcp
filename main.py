from fastapi import FastAPI, UploadFile, File, HTTPException
from google.cloud import storage
import requests
import os
from datetime import datetime, timezone
import uvicorn

app = FastAPI()

# GCS configuration
GCS_BUCKET_NAME = os.getenv("GCS_BUCKET_NAME", "ingestdata-ragops")  

# Airflow configuration
AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://localhost:8080")  # Airflow webserver URL
AIRFLOW_DAG_ID = os.getenv("AIRFLOW_DAG_ID", "rag_ingest_manual_chromadb_server")      # The ID of the DAG that needs triggering
AIRFLOW_USERNAME = os.getenv("AIRFLOW_USERNAME", "airflow")      # Username Airflow 
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD", "airflow")      # Password Airflow

def upload_to_gcs(file: UploadFile, blob_name: str = None):
    try:
        client = storage.Client()
        bucket = client.bucket(GCS_BUCKET_NAME)
        
        folder_prefix = "manual/"
        original_filename = file.filename
        blob_name = blob_name or original_filename  
        full_blob_name = f"{folder_prefix}{blob_name}"
     
        full_blob_name = full_blob_name.lstrip('/')
        
        blob = bucket.blob(full_blob_name)
        
        blob.upload_from_file(file.file, content_type=file.content_type)
        
        gcs_path = f"gs://{GCS_BUCKET_NAME}/{full_blob_name}"
        print(f"Uploaded successfully to folder 'manual/': {gcs_path}")
        return gcs_path
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error uploading to GCS: {str(e)}")
    
def trigger_airflow_dag(gcs_path: str):
    url = f"{AIRFLOW_URL}/api/v1/dags/{AIRFLOW_DAG_ID}/dagRuns"
    
    payload = {
        "dag_run_id": f"manual__{datetime.now().strftime('%Y%m%d_%H%M%S')}",
        "logical_date": datetime.now(timezone.utc).isoformat(),  
        "conf": {
            "gcs_path": gcs_path,
            "filename": os.path.basename(gcs_path)
        }
    }
    
    headers = {"Content-Type": "application/json"}
    
    try:
        response = requests.post(
            url,
            json=payload,
            headers=headers,
            auth=(AIRFLOW_USERNAME, AIRFLOW_PASSWORD)  # Basic Auth
        )
        
        if response.status_code == 200:
            print("Triggered DAG successfully")
            return response.json()
        else:
            raise HTTPException(status_code=response.status_code, detail=f"Airflow error: {response.text}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error triggering DAG: {str(e)}")

@app.post("/upload-and-trigger")
def upload_and_trigger(file: UploadFile = File(...)):
    if not file.filename:
        raise HTTPException(status_code=400, detail="No file provided")
    
    gcs_path = upload_to_gcs(file)
    
    airflow_response = trigger_airflow_dag(gcs_path)
    
    return {
        "message": "File uploaded to GCS and Airflow DAG triggered successfully",
        "gcs_path": gcs_path,
        "airflow_response": airflow_response
    }

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8686, reload=True)