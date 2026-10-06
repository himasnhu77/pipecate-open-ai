"""Tavily search, exposed to the LLM as a TOOL.

This replaces your whole 'Smart Search Guardrails' section (Gate 1 regexes +
Gate 2 Ollama YES/NO classifier). The LLM now decides when to call it,
via native tool calling, in the same request that produces the answer.
"""
import logging
import os

import httpx

log = logging.getLogger("search")


async def tavily_search(query: str) -> str:
    key = os.getenv("TAVILY_API_KEY")
    if not key:
        return "Web search is not configured."
    try:
        async with httpx.AsyncClient(timeout=10) as c:
            r = await c.post(
                "https://api.tavily.com/search",
                json={
                    "api_key": key,
                    "query": query,
                    "max_results": 4,
                    "search_depth": "basic",
                    "include_answer": True,
                },
            )
            r.raise_for_status()
            data = r.json()
    except Exception as e:
        log.error("tavily error: %s", e)
        return "The search failed. Answer from your own knowledge and say you couldn't verify it."

    parts = []
    if data.get("answer"):
        parts.append(f"Direct answer: {data['answer']}")
    for res in data.get("results", [])[:3]:
        if res.get("content"):
            parts.append(f"{res.get('title', '')}: {res['content'][:300]}")
    return "\n".join(parts) or "No results found."


SEARCH_TOOL_DESCRIPTION = (
    "Look up live or recent information on the web: current news, weather, sports scores, "
    "prices, or who currently holds a position. Do NOT use for timeless knowledge, "
    "math, recipes, coding or general chat."
)

SYSTEM_PROMPT = (
    "You are a helpful AI assistant on a phone call. Your replies are spoken aloud: "
    "use 2-4 short sentences, plain words, no markdown, lists or emojis. "
    "Answer from your own knowledge first. Only call web_search for live/recent info; "
    "before calling it, say a very short filler like 'Let me check that.' "
    "Use the caller's memory (if provided) to personalise, and never say you lack real-time data."
)
