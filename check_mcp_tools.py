import asyncio
import os
from mcp.client.sse import sse_client
from mcp import ClientSession

async def main():
    url = os.getenv("MCP_SERVER_URL", "http://127.0.0.1:7860/gradio_api/mcp/sse")
    print(f"Connecting to {url}...")
    try:
        async with sse_client(url) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                tools = await session.list_tools()
                print("\nAvailable Tools:")
                for t in tools.tools:
                    print(f"- Name: {t.name}")
                    print(f"  Desc: {t.description}")
                    print(f"  Schema: {t.inputSchema}")
    except Exception as e:
        print(f"Error: {e!r}")

if __name__ == "__main__":
    asyncio.run(main())
