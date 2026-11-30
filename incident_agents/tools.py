"""Read-only Model Context Protocol server for approved incident runbooks."""
from mcp.server.fastmcp import FastMCP

server = FastMCP("runbook-catalogue")
RUNBOOKS = {
    "latency": "Compare p95 latency with the baseline and inspect slow dependencies.",
    "backlog": "Check queue age, consumer throughput and the last successful acknowledgement.",
    "quality": "Compare the failing evaluation cases with the last approved model version.",
}


@server.tool()
def read_runbook(category: str) -> str:
    """Read the approved guidance for latency, backlog or quality."""
    if category not in RUNBOOKS:
        raise ValueError("Unknown runbook")
    return RUNBOOKS[category]


if __name__ == "__main__":
    server.run(transport="stdio")
