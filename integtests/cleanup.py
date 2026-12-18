"""Cleanup helpers for integration-test data. Kept free of integtest-only dependencies so unit tests can import them."""

import asyncio
import logging

import httpx

from keboola_mcp_server.clients.base import UnknownOutcomeError
from keboola_mcp_server.clients.storage import AsyncStorageClient

LOG = logging.getLogger(__name__)


async def purge_configuration(
    storage_client: AsyncStorageClient, component_id: str, configuration_id: str, max_requests: int = 6
) -> None:
    """
    Test-data cleanup: deletes a configuration until Connection answers 404, i.e. it is gone from the trash too.

    Sends one DELETE at a time (the first moves it to the trash, the second purges it) and repeats after a transient
    5xx, a timeout or a lost response; the client reports a 502/503/504 or a lost response as UnknownOutcomeError.
    The product sends these deletes only when they were provably not processed; for test data a repeat that purges
    instead of trashing is harmless, and a cleanup that gives up on one 503 would leave the object behind and break
    the counts of later tests.
    """
    for attempt in range(max_requests):
        try:
            await storage_client.configuration_delete(component_id, configuration_id)
            continue  # applied: the next DELETE needs no pause, only a failed one does
        except httpx.HTTPStatusError as e:
            if e.response.status_code == 404:
                return
            if e.response.status_code < 500:
                raise
            LOG.warning(f'Cleanup of {component_id}/{configuration_id} got HTTP {e.response.status_code}; repeating.')
        except (UnknownOutcomeError, httpx.TimeoutException) as e:
            LOG.warning(f'Cleanup of {component_id}/{configuration_id} had an unclear outcome ({e}); repeating.')
        await asyncio.sleep(min(2**attempt, 8))
    raise AssertionError(f'Could not delete {component_id}/{configuration_id} in {max_requests} requests.')
