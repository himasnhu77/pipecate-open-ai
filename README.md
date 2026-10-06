# Pipecat voice agent — full setup

Same shape as your JS project: Twilio Media Streams over a WebSocket, one Python
process, exposed with ngrok. `memory.py` (Neo4j) and `search.py` (Tavily tool)
are unchanged from the shared core.

## 0. Files in this folder

| File              | Replaces from your JS project                                    |
|-------------------|--------------------------------------------------------------------|
| `pipecat_agent.py`| `server.js` — Express routes, WS handling, Deepgram/ElevenLabs wiring, the agent loop |
| `memory.py`       | the Neo4j functions (`upsertCaller`, `recallMemory`, `saveMemory`, schema init) |
| `search.py`       | `shouldSearch` + `tavilySearch`, now exposed as an LLM tool instead of regex/classifier gates |
| `requirements.txt`| your `package.json` dependencies                                  |
| `.env.example`    | your `.env`                                                        |

## 1. Install

```bash
python3 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

You'll need an OpenAI API key (platform.openai.com → API keys) — this replaces
the local Ollama model your JS project called. No local model server to run.

And Neo4j running (same as your JS project — Docker is the easiest way if you
don't already have it):

```bash
docker run -d --name neo4j -p 7474:7474 -p 7687:7687 \
  -e NEO4J_AUTH=neo4j/password neo4j:5
```

## 2. Environment variables

Copy `.env.example` to `.env` and fill in:

| Variable              | Where it comes from                                                            |
|-----------------------|----------------------------------------------------------------------------------|
| `TWILIO_ACCOUNT_SID`  | Twilio Console → Account → API keys & tokens (same as your JS `TWILIO_ACCOUNT_SID`) |
| `TWILIO_AUTH_TOKEN`   | same page as above                                                              |
| `TWILIO_PHONE_NUMBER` | Twilio Console → Phone Numbers → your number, in E.164 (`+1...`)                |
| `PUBLIC_URL`          | the `https://...ngrok-free.app` URL ngrok gives you (was `NGROK_URL`)          |
| `DEEPGRAM_API_KEY`    | Deepgram Console → API Keys — same key you already used                        |
| `ELEVEN_LABS_API_KEY` | ElevenLabs → Settings → API Keys — same key you already used                   |
| `TAVILY_API_KEY`      | app.tavily.com → API Keys — same key you already used                          |
| `NEO4J_URI/USER/PASS` | your Neo4j instance — same defaults as your JS `getDriver()`                    |
| `OPENAI_API_KEY`      | platform.openai.com → API keys                                                  |
| `OPENAI_MODEL`        | `gpt-4o-mini` — used for the live conversation (tool calling, streaming)        |
| `OPENAI_EXTRACT_MODEL`| `gpt-4o-mini` — used once at hang-up to extract the memory summary              |

## 3. Run it

```bash
uvicorn pipecat_agent:app --port 3000 --reload
```

This is the same role as `node server.js` in your project.

## 4. ngrok

Same as your original setup, nothing new:

```bash
ngrok http 3000
```

Copy the `https://xxxx.ngrok-free.app` URL it prints into `PUBLIC_URL` in
`.env`, then restart uvicorn so it picks up the new value.

> Free ngrok URLs change every time you restart ngrok. Update `PUBLIC_URL`
> and the Twilio webhook (step 5) each time, or get a reserved domain on
> ngrok's paid plan so the URL stays fixed.

## 5. Twilio configuration

**Inbound calls** (someone calls your Twilio number):
1. Twilio Console → Phone Numbers → Manage → Active Numbers → click your number.
2. Under "Voice Configuration", set "A call comes in" to **Webhook**.
3. URL: `https://xxxx.ngrok-free.app/api/twilio-answer`, method **HTTP POST**.
4. Save.

This is the exact equivalent of your JS `app.all("/api/twilio-answer", ...)`
route — Twilio POSTs here, gets back TwiML that opens a `<Stream>` to your
`/ws` WebSocket, same as it opened `/media-stream` before.

**Outbound calls** (your app calls someone):
```bash
curl -X POST http://localhost:3000/api/call \
  -H "Content-Type: application/json" \
  -d '{"phoneNumber": "+91XXXXXXXXXX"}'
```
Same shape as your JS `POST /api/call`. No console configuration needed for
this direction — Twilio calls back into `/api/twilio-answer` automatically
once the call connects.

**Note on caller identity:** in your JS code, `req.body.From` was used to key
memory. On an *outbound* call, `From` is your own Twilio number, not the
person you called — that would have put all outbound-call memory under your
own number. `pipecat_agent.py` fixes this: it checks `Direction` and uses
`To` for outbound calls, `From` for inbound.

## 6. Deepgram configuration

No dashboard config needed beyond the API key — same as your JS project. The
STT options are set in code, matching what you already had:

```python
DeepgramSTTService(
    api_key=os.environ["DEEPGRAM_API_KEY"],
    live_options=LiveOptions(model="nova-2-phonecall", language="en", smart_format=True),
)
```

Same model (`nova-2-phonecall`, tuned for 8kHz phone audio) as your original
`setupDeepgram()`. The `endpointing: 700` + your manual cooldown/gate logic
is gone — Pipecat's VAD + smart-turn analyzer (already wired into the
pipeline in `pipecat_agent.py`) decide when the caller has stopped talking.

## 7. ElevenLabs configuration

Same voice and model as your JS project, set in code:

```python
ElevenLabsTTSService(
    api_key=os.environ["ELEVEN_LABS_API_KEY"],
    voice_id="JBFqnCBsd6RMkjVDRZzb",   # same voice you used
    model="eleven_turbo_v2",
)
```

Swap `voice_id` for any other ElevenLabs voice ID from your Voice Library if
you want a different voice. Output format/μ-law framing (your `padUlaw`,
`ULAW_FRAME_BYTES` code) is handled internally by `TwilioFrameSerializer` —
you don't need to touch audio bytes yourself.

## 8. What's different from your JS project, mechanically

| Your JS code | Pipecat |
|---|---|
| `isProcessing`, `COOLDOWN`, `gate.ignoreUntil` | Pipeline + turn analyzer manage this; caller can interrupt (barge-in) |
| `NEVER_SEARCH_PATTERNS` regex + Ollama YES/NO classifier | One `web_search` tool; the LLM decides when to call it |
| Wait for full Ollama reply, then TTS the whole thing | Token streaming; TTS starts on the first sentence |
| Manual μ-law padding/framing to Twilio | `TwilioFrameSerializer` handles it |
| Per-turn memory save (`saveMemory` after every exchange) | One extraction at hang-up, from the full transcript |
| `history.splice(...)` trimming at 21 items | Pipecat's context aggregator (add a summarizer if long calls grow the context too much) |

## 9. Test end to end

1. `uvicorn pipecat_agent:app --port 3000`
2. `ngrok http 3000` → copy URL → update `PUBLIC_URL` in `.env` → restart uvicorn
3. Update the Twilio number's webhook to `https://<ngrok-url>/api/twilio-answer`
4. Call your Twilio number from your phone
5. Check memory got saved: `GET http://localhost:3000/api/memory/+91XXXXXXXXXX`
