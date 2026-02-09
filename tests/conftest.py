import os

import pytest
from airflow.utils.db import initdb


@pytest.fixture(autouse=True)
def sample_conn(mocker):
    mocker.patch.dict(
        "os.environ",
        AIRFLOW_CONN_HEX_CONN="http://some:password@https%3A%2F%2Fwww.httpbin.org%2F",
    )


@pytest.fixture(scope="session", autouse=True)
def init_airflow_db():
    os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"
    initdb()
