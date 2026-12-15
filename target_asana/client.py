"""Small Asana transport: deliberately no automatic network/5xx write retries."""

import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests
from hotglue_singer_sdk.target_sdk.client import HotglueSink


class AsanaRecordSink(HotglueSink):
    base_url = "https://app.asana.com/api/1.0"
    allows_externalid = ["projects"]

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # The SDK's class-level list must not leak hashes across target instances.
        self.processed_hashes = []

    def api(self, method, path, data=None, params=None):
        for attempt in range(4):
            response = requests.request(
                method,
                self.base_url + path,
                headers={"Authorization": "Bearer " + self.config["access_token"]},
                json={"data": data} if data is not None else None,
                params=params,
                timeout=30,
            )
            if response.status_code != 429:
                # Do not include response bodies (potential customer data) in errors.
                if not response.ok:
                    raise RuntimeError(f"Asana {method} {path}: HTTP {response.status_code}")
                return response.json()
            if attempt == 3:
                raise RuntimeError("Asana rate limit retry budget exhausted")
            value = response.headers.get("Retry-After")
            try:
                delay = float(value)
            except (TypeError, ValueError):
                try:
                    delay = (
                        parsedate_to_datetime(value) - datetime.now(timezone.utc)
                    ).total_seconds()
                except (TypeError, ValueError):
                    delay = 2**attempt
            # Never retry earlier than requested; fail rather than wait unboundedly.
            if delay > 120:
                raise RuntimeError("Asana Retry-After exceeds bounded wait budget")
            time.sleep(max(0, delay))
        raise AssertionError("unreachable")

    def items(self, path, fields):
        params = {"opt_fields": fields, "limit": 100}
        seen = set()
        while True:
            result = self.api("GET", path, params=params)
            yield from result["data"]
            offset = (result.get("next_page") or {}).get("offset")
            if not offset:
                return
            if offset in seen:
                raise RuntimeError("Asana pagination did not advance")
            seen.add(offset)
            params["offset"] = offset
