
# Deploy Airflow on GCP

## Run the following commands in the terminal to deploy Airflow.

```
sudo apt-get update
chmod +x ./install_docker.sh
bash ./install_docker.sh

echo -e "AIRFLOW_UID=$(id -u)" > .env
AIRFLOW_UID=$(id -u)
sudo mkdir -p ./dags ./logs ./plugins ./config
sudo chown -R ${AIRFLOW_UID}:0 ./dags ./logs ./plugins ./config
chmod -R 775 ./dags ./logs ./plugins ./config
sudo usermod -aG docker ${var.user}
newgrp docker
docker compose up airflow-init
sleep 30
docker compose up
```
## Alternatively, run a bash script as follows:

```
chmod +x ./install_airflow.sh
bash ./install_airflow.sh
```

## Initialize the service to manually trigger the DAG.
```
python main.py
```