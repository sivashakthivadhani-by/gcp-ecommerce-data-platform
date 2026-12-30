"""Persists admin changes, so they survive a restart of the scale-to-zero service."""

from __future__ import annotations

import json


class StateRepository:
    OBJECT = "orders-api/state.json"

    def __init__(self, bucket: str | None):
        self._blob = None
        self._memory: dict = {}
        if bucket:
            from google.cloud import storage

            self._blob = storage.Client().bucket(bucket).blob(self.OBJECT)

    def load(self) -> dict:
        if self._blob is None:
            return dict(self._memory)
        from google.api_core.exceptions import NotFound

        try:
            return json.loads(self._blob.download_as_bytes())
        except NotFound:
            return {}

    def save(self, state: dict) -> None:
        if self._blob is None:
            self._memory = dict(state)
        else:
            self._blob.upload_from_string(json.dumps(state), content_type="application/json")
