import datetime
from http.client import IncompleteRead
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

import pandas as pd
import pytest
from urllib3.exceptions import ProtocolError, ReadTimeoutError

from InfluxDB2json.influxdb2_to_files import get_all_data


@pytest.fixture
def args():
    return SimpleNamespace(
        fields=["temp"],
        groupby="dev-id",
        field_mapping={"temp": "temperature"},
        influxdb_bucket="test",
        measurement="sensors",
        start_time=datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc),
        end_time=datetime.datetime(2024, 1, 2, tzinfo=datetime.timezone.utc),
    )


def reading(timestamp, value):
    return pd.DataFrame([{"result": "", "table": 0, "_time": timestamp, "dev-id": "A", "temp": value}])


@pytest.mark.parametrize(
    "error", [ReadTimeoutError(None, None, "timeout"), ProtocolError(), IncompleteRead(b""), IndexError()]
)
def test_retry_transient_read(args, error):
    client = Mock()
    query = client.query_api.return_value.query_data_frame
    query.side_effect = [error, reading(args.start_time, 5)]
    with patch("time.sleep") as sleep:
        result = get_all_data(args, client, ["A"])
    sleep.assert_called_once_with(1)
    assert query.call_args_list[0] == query.call_args_list[1]
    assert result["temperature"].tolist() == [5]


def test_retry_only_failed_window(args):
    args.end_time += datetime.timedelta(days=60)
    client = Mock()
    query = client.query_api.return_value.query_data_frame
    first = args.start_time
    last = first + datetime.timedelta(days=60)
    query.side_effect = [reading(first, 1), ProtocolError(), pd.DataFrame(), [reading(last, 2)]]
    with patch("time.sleep"):
        result = get_all_data(args, client, ["A"])
    queries = [c.args[0] for c in query.call_args_list]
    assert queries[1] == queries[2]
    assert "range(start:2024-01-01T00:00:00+00:00, stop:2024-01-31T00:00:00+00:00)" in queries[0]
    assert "range(start:2024-01-31T00:00:00+00:00, stop:2024-03-01T00:00:00+00:00)" in queries[1]
    assert "range(start:2024-03-01T00:00:00+00:00, stop:2024-03-02T00:00:00+00:00)" in queries[3]
    assert result["temperature"].tolist() == [1, 2]


@pytest.mark.parametrize("error, delays", [(ProtocolError(), [1, 2]), (ValueError(), [])])
def test_never_return_partial_data(args, error, delays):
    args.end_time += datetime.timedelta(days=30)
    client = Mock()
    query = client.query_api.return_value.query_data_frame
    query.side_effect = [reading(args.start_time, 5)] + [error] * 3
    with patch("time.sleep") as sleep, pytest.raises(type(error)):
        get_all_data(args, client, ["A"])
    assert sleep.call_args_list == [call(delay) for delay in delays]


def test_empty_history_does_not_replace_an_existing_export(args):
    client = Mock()
    client.query_api.return_value.query_data_frame.return_value = pd.DataFrame()
    with pytest.raises(ValueError, match="No measurement records"):
        get_all_data(args, client, ["A"])
