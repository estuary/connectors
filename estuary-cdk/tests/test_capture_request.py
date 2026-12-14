import json

import pytest
from pydantic import BaseModel, ValidationError

from estuary_cdk.capture.task import Request


class Credentials(BaseModel):
    username: str
    password: str


class EndpointConfig(BaseModel):
    credentials: Credentials


class ResourceConfig(BaseModel):
    name: str


class ConnectorState(BaseModel):
    pass


PASSWORD = "hunter2-do-not-log-this"


def test_capture_request_validation_errors_leave_out_the_rejected_config():
    line = json.dumps(
        {
            "validate": {
                "name": "acmeCo/source-test",
                "connectorType": "IMAGE",
                "config": {"credentials": {"password": PASSWORD}},
                "bindings": [],
            }
        }
    )

    with pytest.raises(ValidationError) as exc_info:
        Request[EndpointConfig, ResourceConfig, ConnectorState].model_validate_json(
            line
        )

    message = str(exc_info.value)
    assert "validate.config.credentials.username" in message
    assert "Field required" in message
    assert PASSWORD not in message
