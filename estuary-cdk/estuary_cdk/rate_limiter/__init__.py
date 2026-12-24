"""
Rate limiting for a connector's HTTP requests.

Terms used in this package:
 * Rate limiter: the object that decides when a request may be sent.
 * Attempt: one try at sending a request. A request that's retried makes
   several.
 * Retry: an attempt after the first.
 * Rate limit error: a response in which the API refuses a request because a
   limit was exceeded. An attempt that gets one was rate limited.
 * Scoped session: an HTTP session whose requests go through a rate limiter
   other than its parent session's.
 * Internal request: a request the CDK sends for itself, such as an OAuth
   token exchange.
"""

from ._limiters import AdaptiveDelayRateLimiter
from ._protocols import RateLimiter, RequestAttempt

__all__ = [
    "AdaptiveDelayRateLimiter",
    "RateLimiter",
    "RequestAttempt",
]
