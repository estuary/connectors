import asyncio
import source_opensearch

asyncio.run(source_opensearch.Connector().serve())
