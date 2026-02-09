import datetime
from unittest.mock import MagicMock

import pendulum

from airflow_provider_hex.operators.hex import HexRunProjectOperator

DATA_INTERVAL_START = pendulum.now()
DATA_INTERVAL_END = DATA_INTERVAL_START + datetime.timedelta(days=1)

TEST_TASK_ID = "my_custom_operator_task"


def test_my_custom_operator_execute_no_trigger(requests_mock):
    requests_mock.post(
        "https://www.httpbin.org/api/v1/project/ABC-123/run",
        headers={"Content-Type": "application/json"},
        json={"projectId": "ABC-123", "runId": "1"},
    )

    mock_status = {
        "projectId": "ABC-123",
        "status": "COMPLETED",
        "runUrl": "https://example.com/run/1",
    }
    requests_mock.get(
        "https://www.httpbin.org/api/v1/project/abc-123/run/1",
        headers={"Content-Type": "application/json"},
        json=mock_status,
    )

    operator = HexRunProjectOperator(
        task_id=TEST_TASK_ID,
        hex_conn_id="hex_conn",
        project_id="ABC-123",
        input_parameters={"input_date": str(DATA_INTERVAL_START.date())},
        max_poll_retries=3,
        poll_retry_delay=1,
    )

    context = MagicMock()
    result = operator.execute(context)

    assert result is not None
    json = requests_mock.request_history[0].json()
    assert json["inputParams"]["input_date"][0:4] == str(DATA_INTERVAL_START.year)
    print(json)
    assert json["updateCache"] is False
