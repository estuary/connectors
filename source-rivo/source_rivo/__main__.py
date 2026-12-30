import asyncio

import source_rivo

asyncio.run(source_rivo.Connector().serve())
