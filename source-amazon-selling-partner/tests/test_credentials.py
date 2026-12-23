import logging
from typing import cast

import pytest
from estuary_cdk.capture import request
from estuary_cdk.flow import BaseOAuth2Credentials, ValidationError
from estuary_cdk.http import HTTPError, HTTPMixin

from source_amazon_selling_partner import Connector
from source_amazon_selling_partner.models import (
    EndpointConfig,
    LoginWithAmazonCredentials,
    lwa_credentials,
)
from source_amazon_selling_partner.resources import validate_credentials

from .helpers import make_config


# Guards that configs saved without credentials_title still parse as Login with Amazon.
def test_existing_lwa_config_and_refresh():
    data = make_config(["ATVPDKIKX0DER"]).model_dump(mode="json")
    del data["credentials"]["credentials_title"]
    config = EndpointConfig.model_validate(data)
    assert isinstance(config.credentials, LoginWithAmazonCredentials)
    refresh = lwa_credentials(config.credentials)
    assert isinstance(refresh, BaseOAuth2Credentials)
    assert refresh.grant_type == "refresh_token"
    for key in ("client_id", "client_secret", "refresh_token"):
        assert getattr(refresh, key) == data["credentials"][key]


# Guards that the spec offers only Login with Amazon.
@pytest.mark.asyncio
async def test_spec_has_only_lwa():
    spec = await Connector().spec(logging.getLogger("test"), request.Spec())
    assert spec.oauth2 is None
    assert "OAuth2Credentials" not in str(spec.configSchema)


# Guards the advice a rejected credential gives.
@pytest.mark.asyncio
async def test_credential_error_guidance():
    class Http:
        token_source = None

        async def request_stream(self, *args: object, **kwargs: object):
            raise HTTPError("Amazon rejected authorization", 403)

    with pytest.raises(ValidationError) as exc:
        await validate_credentials(logging.getLogger("test"), cast(HTTPMixin, Http()), make_config(["ATVPDKIKX0DER"]))
    assert exc.value.errors == [
        "Invalid credentials. Please confirm the client ID, client secret and refresh token are correct, "
        "and that the selling account authorized this application in the selected region.\n\nAmazon rejected authorization"
    ]
