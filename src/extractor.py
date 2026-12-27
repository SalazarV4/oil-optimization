import csv
import logging
import os
import sys
import time
from typing import Any

import yaml
from requests import Session
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

SECRET_EIA = os.getenv("EIA_API_KEY")
SECRET_FRED = os.getenv("FRED_API_KEY")
DATA_DIR = '../data/raw'
API_CONFIG_PATH = "../config/api_config.yml"

logging.basicConfig(
                    level=logging.INFO,
                    format="%(asctime)s | %(name)s | %(levelname)s | %(lineno)d | %(message)s",
                    handlers=[
                    logging.FileHandler("myapp.log"),
                    logging.StreamHandler(sys.stdout),
                    ],
                    force=True
                    )

logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)

with open(API_CONFIG_PATH, encoding='utf-8') as yaml_file:
    print(yaml_file)
    api_config = yaml.safe_load(yaml_file)

def get_request(session: Session, url:str, payload: dict[str, Any] | None = None):
    try:
        if not payload:
            logger.warning("No payload provided for request.")

        r = session.get(url=url, timeout=10, params=payload)
        logger.debug("Status code: %s", r.status_code)

        r.raise_for_status()

        time.sleep(5)

        if not r.content:
            logger.warning("No content returned for request.")
            return None

        return r.json()
    except Exception as e:
        logger.error("Error downloading from %s", url)

def save_to_csv(data: list[dict[str, Any]], data_dir: str, filename: str):
    file_path = f"{data_dir}/{filename}.csv"

    with open(file_path, "w", newline="", encoding="utf-8") as f:

        logger.debug("Saving %s rows on %s", len(data), file_path)
        writer = csv.DictWriter(f, fieldnames=data[0].keys())
        writer.writeheader()
        writer.writerows(data)

    logger.info("%s.csv successfully created", filename)


def eia_api_extractor(http_session: Session, api_key: str, filename: str, request_dict: dict[str, Any]):

    data_list = []
    request_dict['payload']['api_key'] = api_key
    offset = 0
    num_rows = 5000
    total_records = None
    len_rows = 0

    while total_records is None or offset < total_records:
        payload = request_dict['payload'].copy()
        payload["offset"] = offset
        payload["length"] = num_rows

        logger.debug("Sending HTTP request...")
        data = get_request(session=http_session, url=request_dict["url"], payload=payload)

        total_records = int(data['response']['total'])
        json_data = data['response']['data']
        len_rows += len(json_data)

        logger.info("Retrieved rows %s/%s", len_rows, total_records)

        if not json_data:
            break

        data_list.extend(json_data)

        offset += num_rows

    save_to_csv(data=data_list, data_dir=f"{DATA_DIR}/EIA", filename=filename)

def fred_api_extractor(http_session: Session, api_key: str, filename: str, request_dict: dict[str, Any]):
    request_dict["api_key"] = api_key

    logger.debug("Sending HTTP request for %s", filename)

    data = get_request(session=http_session, url=api_config["fred_api"]["url"], payload=request_dict)

    json_data = data["observations"]

    save_to_csv(data=json_data, data_dir=f"{DATA_DIR}/FRED", filename=filename)

# defining retry configuration for http session
retries = Retry(total=5, backoff_factor=0.1)
adapter = HTTPAdapter(max_retries=retries)


if __name__ == "__main__":
    with Session() as s:
        s.mount('https://', adapter)

        for key, params_dict in api_config['eia_api'].items():
            eia_api_extractor(http_session=s, api_key=SECRET_EIA, filename=key, request_dict=params_dict)

        for key, params_dict in api_config["fred_api"]["payload"].items():
            fred_api_extractor(http_session=s, api_key=SECRET_FRED, filename=key, request_dict=params_dict)
