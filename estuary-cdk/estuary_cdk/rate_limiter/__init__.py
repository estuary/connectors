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
 * Limit: a rule on how many requests may be sent, set by an API or declared
   by a connector.
 * Window: the span of time a limit counts requests over.
 * Gate: one condition a request must meet before a rate limiter lets it go,
   such as a limit or a pause.
 * Pause: a period after a rate limit error in which a gate lets no request
   go.
"""

from ._limiters import AdaptiveDelayRateLimiter, GatedRateLimiter
from ._protocols import SHORTEST_WAIT, Gate, RateLimiter, RequestAttempt

# The gates in `gates.py` aren't re-exported here, so an import of one shows
# that it's a gate.
__all__ = [
    "AdaptiveDelayRateLimiter",
    "Gate",
    "GatedRateLimiter",
    "RateLimiter",
    "RequestAttempt",
    "SHORTEST_WAIT",
]
