"""LiveKit Agents version.

Run:  python livekit_agent.py dev        (or `start` in production)
Phone path: Twilio Elastic SIP trunk -> LiveKit SIP -> room -> this worker.
"""
import logging
import os

from dotenv import load_dotenv
from livekit.agents import (
    Agent,
    AgentSession,
    JobContext,
    RunContext,
    WorkerOptions,
    cli,
    function_tool,
)
from livekit.plugins import deepgram, elevenlabs, openai, silero
from livekit.plugins.turn_detector.multilingual import MultilingualModel

import memory
from search import SEARCH_TOOL_DESCRIPTION, SYSTEM_PROMPT, tavily_search

load_dotenv()
log = logging.getLogger("livekit-agent")


class PhoneAgent(Agent):
    def __init__(self, memory_ctx: str | None):
        super().__init__(instructions=SYSTEM_PROMPT + (memory_ctx or ""))

    @function_tool
    async def web_search(self, context: RunContext, query: str) -> str:
        """Look up live or recent information on the web (news, weather, scores,
        prices, current office holders). Not for timeless knowledge or general chat.

        Args:
            query: Short search query.
        """
        log.info("tavily: %s", query)
        return await tavily_search(query)


async def entrypoint(ctx: JobContext):
    await ctx.connect()
    participant = await ctx.wait_for_participant()  # the SIP caller
    phone = participant.attributes.get("sip.phoneNumber") or participant.identity
    call_id = ctx.room.name
    log.info("call %s from %s", call_id, phone)

    await memory.init_schema()
    await memory.upsert_caller(phone)
    memory_ctx = await memory.recall(phone)

    session = AgentSession(
        stt=deepgram.STT(model="nova-2-phonecall", language="en", smart_format=True),
        llm=openai.LLM(model=os.getenv("OPENAI_MODEL", "gpt-4o-mini")),
        tts=elevenlabs.TTS(voice_id="JBFqnCBsd6RMkjVDRZzb", model="eleven_turbo_v2"),
        vad=silero.VAD.load(),
        turn_detection=MultilingualModel(),  # semantic end-of-turn (replaces endpointing:700 + cooldown)
        min_endpointing_delay=0.4,
        max_endpointing_delay=3.0,
        preemptive_generation=True,  # start LLM before the turn is confirmed over
    )

    async def save_on_hangup():
        turns = [
            (i.role, i.text_content)
            for i in session.history.items
            if i.type == "message" and i.role in ("user", "assistant") and i.text_content
        ]
        await memory.save_call_memory(phone, call_id, turns)

    ctx.add_shutdown_callback(save_on_hangup)

    await session.start(room=ctx.room, agent=PhoneAgent(memory_ctx))
    await session.generate_reply(
        instructions=(
            "Welcome the caller back warmly, mention you remember past chats, and ask how you can help."
            if memory_ctx
            else "Greet the caller, say you can answer questions and look things up live, and ask what they'd like to know."
        )
    )


if __name__ == "__main__":
    cli.run_app(WorkerOptions(entrypoint_fnc=entrypoint, agent_name="phone-agent"))
