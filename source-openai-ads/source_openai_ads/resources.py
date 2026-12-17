from logging import Logger

from estuary_cdk.capture import common, Task
from estuary_cdk.flow import ValidationError
from estuary_cdk.http import HTTPError, HTTPMixin, TokenSource

from .api import API

from .models import EndpointConfig


async def validate_credentials(log: Logger, http: HTTPMixin, config: EndpointConfig):
    """Confirm the configured credentials authenticate against the provider."""
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)

    try:
        await http.request(log, f"{API}/ad_account")
    except HTTPError as err:
        if err.code == 401:
            msg = f"Invalid API key. Please confirm the provided OpenAI Ads API key is correct.\n\n{err.message}"
        else:
            msg = f"Encountered error validating API key.\n\n{err.message}"

        raise ValidationError([msg])


async def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[common.Resource]:
    """Enumerate every stream the connector exposes."""
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)

    # `add-stream` inserts resources here, in the module order. Empty until the first stream is added.
    return []
