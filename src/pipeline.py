from prefect import task, flow
from raw import etl_raw
from silver import etl_silver
import yaml

with open("../config_dev.yaml", "r") as f:
    config = yaml.safe_load(f)


#print(config["input_path"])

@task
def run_etl_raw(input_path: str, silver_path: str):
    etl = etl_raw()
    etl.run(config["input_path"], config["silver_path"])

@task
def run_etl_silver(silver_path: str, gold_path: str):
    etl = etl_silver()
    etl.run(config["silver_path"], config["gold_path"])

@flow(name="ETL Pipeline")
def etl_pipeline(input_path: str, silver_path: str, gold_path: str):
    run_etl_raw(input_path, silver_path)
    run_etl_silver(silver_path, gold_path, wait_for=[run_etl_raw])


if __name__ == "__main__":
    etl_pipeline(config["input_path"], config["silver_path"], config["gold_path"])