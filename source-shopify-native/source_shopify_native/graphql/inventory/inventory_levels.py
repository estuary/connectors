from datetime import datetime
from logging import Logger
import json
from typing import Any, AsyncGenerator

from ...models import ShopifyGraphQLResource, StoreCapabilities
from ...utils import dt_to_str


class InventoryLevels(ShopifyGraphQLResource):
    NAME = "inventory_levels"
    QUERY_ROOT = "locations"
    QUALIFYING_SCOPES = [{"read_inventory"}]
    QUERY = """
    id
    createdAt
    updatedAt
    canDeactivate
    deactivationAlert
    item {
        id
        legacyResourceId
    }
    location {
        id
        legacyResourceId
    }
    quantities(names: ["available", "incoming", "committed", "damaged", "on_hand", "quality_control", "reserved", "safety_stock"]) {
        id
        name
        quantity
        updatedAt
    }
    """

    @staticmethod
    def build_query(
        start: datetime,
        end: datetime,
        first: int | None = None,
        after: str | None = None,
        capabilities: StoreCapabilities | None = None,
    ) -> str:
        # An inventory item's updatedAt doesn't move when its levels' quantities change, so
        # the window filters each location's levels by their own updatedAt. Without
        # `includeInactive` and `includeLegacy`, `locations` leaves out deactivated locations
        # and fulfillment services' locations.
        return f"""
        {{
            {InventoryLevels.QUERY_ROOT}(includeInactive: true, includeLegacy: true) {{
                edges {{
                    node {{
                        id
                        inventoryLevels(
                            query: "updated_at:>='{dt_to_str(start)}' AND updated_at:<='{dt_to_str(end)}'"
                        ) {{
                            edges {{
                                node {{
                                    {InventoryLevels.QUERY}
                                }}
                            }}
                        }}
                    }}
                }}
            }}
        }}
        """

    @staticmethod
    async def process_result(
        log: Logger, lines: AsyncGenerator[bytes, None]
    ) -> AsyncGenerator[dict, None]:
        async for line in lines:
            record: dict[str, Any] = json.loads(line)
            id: str = record.get("id", "")

            if "gid://shopify/InventoryLevel/" in id:
                yield record
            elif "gid://shopify/Location/" not in id:
                log.error("Unidentified line in JSONL response.", record)
                raise RuntimeError()
