import asyncio

import source_amplitude_native

asyncio.run(source_amplitude_native.Connector().serve())
