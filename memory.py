"""Neo4j graph memory (shared by the LiveKit and Pipecat agents).

Same graph model as your JS code: Caller -[:HAS_MEMORY]-> Memory,
Caller -[:MENTIONED]-> Entity, Memory -[:INVOLVES]-> Entity.

Change vs JS: memory is extracted ONCE at end of call from the full transcript
(1 LLM call per call, better summaries) instead of after every turn.
Extraction now uses OpenAI instead of a local Ollama model.
"""
import json
import logging
import os

from neo4j import AsyncGraphDatabase
from openai import AsyncOpenAI

log = logging.getLogger("memory")

EXTRACT_MODEL = os.getenv("OPENAI_EXTRACT_MODEL", "gpt-4o-mini")

_driver = None
_openai: AsyncOpenAI | None = None


def _get_driver():
    global _driver
    if _driver is None:
        _driver = AsyncGraphDatabase.driver(
            os.getenv("NEO4J_URI", "bolt://localhost:7687"),
            auth=(os.getenv("NEO4J_USER", "neo4j"), os.getenv("NEO4J_PASS", "password")),
        )
    return _driver


def _get_openai() -> AsyncOpenAI:
    global _openai
    if _openai is None:
        _openai = AsyncOpenAI(api_key=os.environ["OPENAI_API_KEY"])
    return _openai


async def _run(query: str, params: dict | None = None) -> list[dict]:
    try:
        async with _get_driver().session() as s:
            res = await s.run(query, params or {})
            return await res.data()
    except Exception as e:  # memory must never break a call
        log.error("neo4j error: %s", e)
        return []


async def init_schema():
    await _run("CREATE INDEX caller_phone IF NOT EXISTS FOR (c:Caller) ON (c.phone)")
    await _run("CREATE INDEX entity_name IF NOT EXISTS FOR (e:Entity) ON (e.name)")


async def upsert_caller(phone: str):
    await _run(
        """MERGE (c:Caller {phone: $phone})
           ON CREATE SET c.firstSeen = datetime(), c.lastSeen = datetime()
           ON MATCH  SET c.lastSeen = datetime()""",
        {"phone": phone},
    )


async def recall(phone: str) -> str | None:
    """Return a context string for the system prompt, or None for new callers."""
    mems = await _run(
        """MATCH (:Caller {phone: $p})-[:HAS_MEMORY]->(m:Memory)
           RETURN m.text AS text ORDER BY m.timestamp DESC LIMIT 12""",
        {"p": phone},
    )
    ents = await _run(
        """MATCH (:Caller {phone: $p})-[:MENTIONED]->(e:Entity)
           RETURN e.name AS name, e.type AS type LIMIT 25""",
        {"p": phone},
    )
    if not mems and not ents:
        return None
    ctx = "\n\n=== Caller long-term memory (knowledge graph) ===\n"
    if ents:
        ctx += "Known entities: " + ", ".join(f"{e['name']} ({e['type']})" for e in ents) + "\n"
    if mems:
        ctx += "Past conversation memories (newest first):\n"
        ctx += "\n".join(f"  {i+1}. {m['text']}" for i, m in enumerate(mems))
    ctx += "\n=== Use this to personalise answers; don't recite it unprompted ==="
    return ctx


async def _extract(transcript: str) -> dict:
    prompt = (
        "You extract memory for a phone assistant's knowledge graph.\n"
        f"Call transcript:\n{transcript}\n\n"
        'Return ONLY JSON: {"summary": "<1-2 sentences: key facts/preferences shared>", '
        '"entities": [{"name": "<lowercase>", "type": "Person|Place|Topic|Preference|Fact"}]}. '
        'If nothing memorable: {"summary": "", "entities": []}.'
    )
    try:
        resp = await _get_openai().chat.completions.create(
            model=EXTRACT_MODEL,
            messages=[{"role": "user", "content": prompt}],
            response_format={"type": "json_object"},
            temperature=0,
        )
        return json.loads(resp.choices[0].message.content)
    except Exception as e:
        log.warning("memory extraction skipped: %s", e)
        return {"summary": "", "entities": []}


async def save_call_memory(phone: str, call_id: str, turns: list[tuple[str, str]]):
    """turns = [("user"|"assistant", text), ...]. Call at hang-up."""
    if not phone or not any(r == "user" for r, _ in turns):
        return
    transcript = "\n".join(f"{r.upper()}: {t}" for r, t in turns)
    data = await _extract(transcript)
    summary = (data.get("summary") or "").strip()
    if not summary:
        return
    ents = [
        {"name": e["name"].strip().lower(), "type": e.get("type", "Topic")}
        for e in data.get("entities", [])
        if isinstance(e, dict) and e.get("name", "").strip()
    ]
    log.info("saving memory [%s]: %s", phone, summary)
    await _run(
        """MATCH (c:Caller {phone: $phone})
           CREATE (m:Memory {text: $summary, timestamp: datetime(), callId: $call_id})
           CREATE (c)-[:HAS_MEMORY]->(m)
           WITH c, m
           UNWIND $ents AS ent
           MERGE (e:Entity {name: ent.name}) ON CREATE SET e.type = ent.type
           MERGE (c)-[:MENTIONED]->(e)
           MERGE (m)-[:INVOLVES]->(e)""",
        {"phone": phone, "summary": summary, "call_id": call_id, "ents": ents},
    )
