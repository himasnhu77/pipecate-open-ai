"""Pipecat version — closest 1:1 port of your JS server (Twilio Media Streams over WebSocket).

Run:  uvicorn pipecat_agent:app --port 3000     (then expose with ngrok, as before)
"""
import asyncio
import json
import logging
import os
from urllib.parse import urlparse
from xml.sax.saxutils import quoteattr

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request, Response, WebSocket
from twilio.base.exceptions import TwilioRestException
from twilio.rest import Client as TwilioClient

from pipecat.adapters.schemas.function_schema import FunctionSchema
from pipecat.adapters.schemas.tools_schema import ToolsSchema
from pipecat.audio.turn.smart_turn.local_smart_turn_v3 import LocalSmartTurnAnalyzerV3
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.frames.frames import LLMRunFrame, TTSSpeakFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.services.deepgram.stt import DeepgramSTTService, LiveOptions
from pipecat.services.elevenlabs.tts import ElevenLabsTTSService
from pipecat.services.llm_service import FunctionCallParams
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from pipecat.turns.user_stop import TurnAnalyzerUserTurnStopStrategy
from pipecat.turns.user_turn_strategies import UserTurnStrategies

import memory
from search import SEARCH_TOOL_DESCRIPTION, SYSTEM_PROMPT, tavily_search

load_dotenv(override=True)
log = logging.getLogger("pipecat-agent")
app = FastAPI()


def _env(name: str) -> str:
    value = (os.environ.get(name) or "").strip()
    if not value:
        raise HTTPException(status_code=500, detail=f"Missing {name} in .env")
    return value


def _twilio_client() -> TwilioClient:
    sid = _env("TWILIO_ACCOUNT_SID")
    if not sid.startswith("AC"):
        raise HTTPException(
            status_code=400,
            detail=(
                "TWILIO_ACCOUNT_SID must be the Account SID from Twilio Console "
                "(starts with AC). You pasted an API key/secret into that field."
            ),
        )
    return TwilioClient(sid, _env("TWILIO_AUTH_TOKEN"))


@app.on_event("startup")
async def _startup():
    await memory.init_schema()


# ---------- Twilio REST (same as your JS routes) ----------

@app.post("/api/call")
async def make_call(body: dict):
    client = _twilio_client()
    try:
        call = await asyncio.to_thread(
            client.calls.create,
            to=body["phoneNumber"],
            from_=_env("TWILIO_PHONE_NUMBER"),
            url=f"{_env('PUBLIC_URL').rstrip('/')}/api/twilio-answer",
        )
    except TwilioRestException as exc:
        if exc.code == 20003 or exc.status == 401:
            raise HTTPException(
                status_code=401,
                detail=(
                    "Twilio rejected the credentials in .env (error 20003). "
                    "In Twilio Console open Account → API keys & tokens, copy the "
                    "Auth Token that belongs to this Account SID (not an API Key secret), "
                    "paste it as TWILIO_AUTH_TOKEN, then restart uvicorn."
                ),
            ) from exc
        raise HTTPException(status_code=exc.status or 502, detail=str(exc)) from exc
    return {"success": True, "sid": call.sid}


@app.api_route("/api/twilio-answer", methods=["GET", "POST"])
async def twilio_answer(request: Request):
    form = await request.form()
    # Bug fix vs JS: on OUTBOUND calls `From` is your Twilio number, so memory was keyed to
    # the wrong person. The human is `To` there.
    outbound = str(form.get("Direction", "")).startswith("outbound")
    caller = form.get("To") if outbound else form.get("From")
    parsed = urlparse(_env("PUBLIC_URL"))
    host = parsed.netloc or parsed.path.split("/")[0]
    twiml = (
        f'<Response><Connect><Stream url="wss://{host}/ws">'
        f"<Parameter name=\"callerPhone\" value={quoteattr(str(caller or ''))}/>"
        f"</Stream></Connect></Response>"
    )
    return Response(content=twiml, media_type="text/xml")


@app.get("/api/memory/{phone}")
async def get_memory(phone: str):
    return {"phone": phone, "context": await memory.recall(phone)}


# ---------- WebSocket: one bot per call ----------

@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket):
    await websocket.accept()
    frames = websocket.iter_text()
    await frames.__anext__()  # Twilio "connected" event
    start = json.loads(await frames.__anext__())["start"]  # Twilio "start" event
    await run_bot(
        websocket,
        stream_sid=start["streamSid"],
        call_sid=start["callSid"],
        phone=(start.get("customParameters") or {}).get("callerPhone") or None,
    )


async def run_bot(websocket: WebSocket, stream_sid: str, call_sid: str, phone: str | None):
    if phone:
        await memory.upsert_caller(phone)
    memory_ctx = await memory.recall(phone) if phone else None

    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            serializer=TwilioFrameSerializer(
                stream_sid=stream_sid,
                call_sid=call_sid,
                account_sid=os.environ["TWILIO_ACCOUNT_SID"],
                auth_token=os.environ["TWILIO_AUTH_TOKEN"],
            ),
        ),
    )

    stt = DeepgramSTTService(
        api_key=os.environ["DEEPGRAM_API_KEY"],
        live_options=LiveOptions(model="nova-2-phonecall", language="en", smart_format=True),
    )
    llm = OpenAILLMService(
        api_key=os.environ["OPENAI_API_KEY"],
        model=os.getenv("OPENAI_MODEL", "gpt-4o-mini"),
    )
    tts = ElevenLabsTTSService(
        api_key=os.environ["ELEVEN_LABS_API_KEY"],
        voice_id="JBFqnCBsd6RMkjVDRZzb",
        model="eleven_turbo_v2",
    )

    # --- tool calling (replaces Gate 1 + Gate 2) ---
    async def web_search(params: FunctionCallParams):
        await params.result_callback(await tavily_search(params.arguments["query"]))

    llm.register_function("web_search", web_search)

    @llm.event_handler("on_function_calls_started")
    async def _filler(service, function_calls):
        await tts.queue_frame(TTSSpeakFrame("Let me check that."))

    tools = ToolsSchema(standard_tools=[
        FunctionSchema(
            name="web_search",
            description=SEARCH_TOOL_DESCRIPTION,
            properties={"query": {"type": "string", "description": "Short search query"}},
            required=["query"],
        )
    ])

    context = LLMContext(
        messages=[{"role": "system", "content": SYSTEM_PROMPT + (memory_ctx or "")}],
        tools=tools,
    )
    # Pipecat 1.x: VAD + smart-turn live on the user aggregator, not the transport.
    # Short VAD silence (0.2s) hands off quickly; Smart Turn decides if the user is really done.
    agg = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(
            vad_analyzer=SileroVADAnalyzer(params=VADParams(stop_secs=0.2)),
            user_turn_strategies=UserTurnStrategies(
                stop=[TurnAnalyzerUserTurnStopStrategy(turn_analyzer=LocalSmartTurnAnalyzerV3())]
            ),
        ),
    )

    pipeline = Pipeline([
        transport.input(),   # Twilio μ-law -> PCM
        stt,                 # Deepgram (streaming)
        agg.user(),          # collects user turn (VAD + smart-turn decide when it's over)
        llm,                 # OpenAI, streams tokens, may call web_search
        tts,                 # ElevenLabs, starts speaking on the first sentence
        transport.output(),  # PCM -> Twilio μ-law
        agg.assistant(),     # records what was actually spoken (respects barge-in)
    ])

    task = PipelineTask(
        pipeline,
        params=PipelineParams(audio_in_sample_rate=8000, audio_out_sample_rate=8000),
    )

    @transport.event_handler("on_client_connected")
    async def _connected(transport, client):
        greeting = (
            "Welcome the caller back warmly, mention you remember past chats, ask how you can help."
            if memory_ctx
            else "Greet the caller, say you can answer questions and look things up live, ask what they'd like to know."
        )
        context.add_message({"role": "system", "content": greeting})
        await task.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_disconnected")
    async def _disconnected(transport, client):
        turns = [
            (m["role"], m["content"])
            for m in context.messages
            if m.get("role") in ("user", "assistant") and isinstance(m.get("content"), str) and m["content"]
        ]
        if phone:
            asyncio.create_task(memory.save_call_memory(phone, call_sid, turns))
        await task.cancel()

    await PipelineRunner(handle_sigint=False).run(task)