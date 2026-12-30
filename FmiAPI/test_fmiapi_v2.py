import datetime
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd
from requests.exceptions import ConnectionError

import fmiapi_v2


def test_retry_download_with_fresh_arguments(monkeypatch):
    args = SimpleNamespace(
        start_time=datetime.datetime(2024, 1, 1),
        end_time=datetime.datetime(2024, 1, 2),
        timestep=10,
        stored_query_id="test",
        fmisid=["123"],
    )
    attempts = []

    def download(query_id, args):
        attempts.append(args.copy())
        args.pop()
        if len(attempts) == 1:
            raise ConnectionError("reset")
        return "response"

    monkeypatch.setattr(fmiapi_v2, "download_stored_query", download)
    monkeypatch.setattr(fmiapi_v2, "extract_station_data", lambda response: pd.DataFrame({"temperature": [5]}))
    with patch("time.sleep") as sleep, patch.object(fmiapi_v2, "save_dataframe_wfs") as save:
        result = fmiapi_v2.get_data(args)
    sleep.assert_called_once_with(1)
    assert attempts[0] == attempts[1]
    save.assert_called_once_with(result, args)
