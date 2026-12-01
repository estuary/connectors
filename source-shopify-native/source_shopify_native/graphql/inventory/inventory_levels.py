from datetime import datetime
from logging import Logger
import json
from typing import Any, AsyncGenerator

from ...models import ShopifyGraphQLResource, StoreCapabilities


class InventoryLevels(ShopifyGraphQLResource):
    NAME = "inventory_levels"
    QUERY_ROOT = "inventoryItems"
    QUALIFYING_SCOPES = {"read_inventory"}
    QUERY = """
    inventoryLevels {
        edges {
            node {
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
            }
        }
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
        return InventoryLevels.build_query_with_fragment(
            start,
            end,
            first=first,
            after=after,
            capabilities=capabilities,
        )

    @staticmethod
    async def process_result(
        log: Logger, lines: AsyncGenerator[bytes, None]
    ) -> AsyncGenerator[dict, None]:
        async for line in lines:
            record: dict[str, Any] = json.loads(line)
            id: str = record.get("id", "")

            if "gid://shopify/InventoryLevel/" in id:
                yield record
            elif "gid://shopify/InventoryItem/" not in id:
                log.error("Unidentified line in JSONL response.", record)
                raise RuntimeError()
