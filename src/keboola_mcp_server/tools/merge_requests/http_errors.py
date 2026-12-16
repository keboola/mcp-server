"""Reading the JSON body of a Storage API error response, shared by the merge-request modules."""

from typing import Any

import httpx


def error_body(exc: httpx.HTTPStatusError) -> dict[str, Any]:
    """The error response's JSON object, or `{}` when the body is not a JSON object."""
    try:
        body = exc.response.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}
