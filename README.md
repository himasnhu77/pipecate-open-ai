# Voice Agent System Design: Pipecat, Turn-Taking, Orchestration and Scale

This document extends the README of the Twilio + Pipecat phone agent and also covers the browser WebRTC + avatar agent. Numbers marked (start) are starting points to confirm with load tests, not guarantees.

## 1. Goals

| Goal | Target (start) |
| --- | --- |
| Voice-to-voice latency, phone | p50 under 1.0 s, p95 under 1.8 s |
| Voice-to-voice latency, avatar | p50 under 1.5 s (avatar adds 200-500 ms) |
| Barge-in | bot audio silent within 300 ms of the caller starting to speak |
| Deploys | zero dropped calls (drain, never kill) |
| Cost | hard caps per call, per tenant and per provider |
| Throughput | 1k calls/minute call setup, with N concurrent calls bounded by worker capacity |

Two different numbers matter and are often mixed up: call setup rate (calls started per minute, a rate-limiting problem) and concurrency (calls alive at once, a capacity problem). Section 9 handles each with a different Redis structure.

## 2. System context

```
 PSTN caller --> Twilio --(HTTPS webhook)--> [Gateway] --TwiML <Stream wss://worker-N>--+
                                                                                         v
 Browser --(HTTPS offer + one-time token)--> [Gateway] --picks worker--> [Agent Worker: Pipecat, Python]
    <=========== WebRTC audio/video (UDP, TURN when needed) ============>      |    |    |
                                                                              |    |    +--> Deepgram (STT)
                                                                              |    +-------> LLM (OpenAI, or local)
                                                                              +------------> ElevenLabs (TTS) --> Simli (avatar)

 Shared state:  Redis      admission, rate limits, call registry, worker heartbeats, event stream
                Postgres   tenants, calls, billing
                Neo4j      caller memory (recall at start, write at hang-up)
                S3         recordings, transcripts          Queue: post-call jobs
```

Three rules shape everything below:

1. The media plane (audio and video) goes directly between the caller side and one worker. It never goes through a message bus or a database.
2. A call is pinned to exactly one worker for its whole life. All per-call state lives in that worker's memory.
3. Everything that must survive a worker crash (call registry, leases, events, memory) lives outside the worker.

## 3. Pipecat internals

### 3.1 Frames

Everything in Pipecat is a frame travelling through a chain of processors. Three families:

| Family | Behavior | Examples |
| --- | --- | --- |
| SystemFrame | high priority, bypasses data queues, handled immediately | StartFrame, CancelFrame, InterruptionFrame, user and bot speaking events |
| DataFrame | ordered payload | InputAudioRawFrame, TranscriptionFrame, LLMTextFrame, TTSAudioRawFrame, OutputAudioRawFrame |
| ControlFrame | ordered state markers | EndFrame, LLMFullResponseStartFrame / EndFrame, TTSStartedFrame / StoppedFrame |

Frame class names move between releases (checked against 0.0.108). Read the release notes on every upgrade and pin the version.

### 3.2 Processors, pipeline, task, runner

- A FrameProcessor receives frames in process\_frame and forwards them with push\_frame(frame, direction), downstream or upstream. Each processor has a priority queue for system frames and a separate task for ordered frames, so an interruption can cancel in-flight work without waiting behind queued audio.
- A Pipeline links processors into a chain. ParallelPipeline runs branches side by side (useful for fallback providers or multilingual paths).
- A PipelineTask wraps the pipeline with source and sink, heartbeats, metrics, observers and an RTVI processor (visible in the debug logs). One call is one PipelineTask.
- A PipelineRunner runs tasks. Many calls are many tasks on the same asyncio event loop.

### 3.3 The pipelines in this project

```
Browser: transport.input -> STT -> user transcript fwd -> user aggregator (VAD + turn strategies)
         -> LLM -> TTS -> agent transcript fwd -> avatar (Simli) -> transport.output -> assistant aggregator

Phone:   Twilio WebSocket transport (TwilioFrameSerializer: 8 kHz mu-law <-> PCM, resampled for VAD and STT)
         -> same chain, without the avatar step
```

### 3.4 Interruption (barge-in) mechanics

1. VAD detects speech while the bot is speaking.
2. The user aggregator applies the interruption strategy (for example, a minimum number of words).
3. An InterruptionFrame is pushed through the pipeline. Every processor cancels in-flight work and drops queued data frames.
4. TTS cancels its streaming context, the output transport flushes buffered audio, and the avatar clears its buffer.
5. The assistant aggregator commits only the text that was actually spoken (using word timestamps), so the LLM does not believe it said the whole reply.

### 3.5 Where the CPU goes

Most of a call is network I/O (WebSockets to STT, LLM and TTS), which asyncio handles well. The CPU-bound parts are Silero VAD and Smart Turn (both ONNX), resampling, audio encode and decode, and WebRTC itself (aiortc: SRTP, and video encode for the avatar, which is the heaviest piece). Because of the GIL, one Python process uses about one core. Scale with processes, and watch event-loop lag (section 11): if the loop stalls for tens of milliseconds, callers hear glitches.

## 4. Audio, VAD, turn-taking and silence

### 4.1 Audio formats

| Path | Format | Note |
| --- | --- | --- |
| Twilio Media Streams | 8 kHz mu-law | use the phone-tuned STT model (nova-2-phonecall) |
| Browser WebRTC | Opus, 48 kHz | browser echo cancellation and noise suppression on |
| STT and VAD input | 16 kHz PCM | resampled at the transport boundary |
| TTS output | 16-24 kHz PCM | resampled to 8 kHz mu-law for Twilio |

### 4.2 Silero VAD

Silero is a small neural voice activity detector (ONNX). At 16 kHz it looks at 32 ms windows (512 samples) and outputs a speech probability. Pipecat wraps it in a state machine: QUIET -> STARTING -> SPEAKING -> STOPPING -> QUIET.

| Parameter | Meaning | Start |
| --- | --- | --- |
| confidence | probability above which a window counts as speech | 0.7 |
| start\_secs | speech must last this long before SPEAKING | 0.2 |
| stop\_secs | silence needed before the user is considered done | 0.2-0.3 with Smart Turn, 0.6-0.8 without |
| min\_volume | ignore very quiet audio | 0.6 |

Defaults have changed between releases, so set them explicitly. Tuning:

| Symptom | Change |
| --- | --- |
| Bot cuts people off mid-sentence | raise stop\_secs, or rely on Smart Turn |
| Bot is slow to answer | lower stop\_secs |
| Bot reacts to noise, coughs, TV | raise confidence and start\_secs |
| Bot misses quiet speakers | lower confidence and min\_volume |

### 4.3 Turn-taking: four layers

| Layer | Question it answers | Tool |
| --- | --- | --- |
| 1. Acoustic | Is someone making speech sounds right now? | Silero VAD, 32 ms granularity |
| 2. STT endpointing | Did the recognizer finalize an utterance? | Deepgram endpointing and utterance-end events (replaces the old manual 700 ms endpointing and cooldown logic) |
| 3. Semantic | Is the person finished, or just pausing mid-thought (a phone number, a list)? | Smart Turn v3, an audio-based ONNX classifier. Building the aggregator in 0.0.108 loaded it by default |
| 4. LLM level | Is the transcript a complete request? | optional incomplete-turn filtering in the LLM settings |

Turn state machine:

```
IDLE --VAD start--> USER_SPEAKING --VAD stop (stop_secs)--> CHECK_COMPLETE
CHECK_COMPLETE --complete--> BOT_THINKING --first TTS audio--> BOT_SPEAKING --done--> IDLE
CHECK_COMPLETE --incomplete--> wait up to a timeout (start 2-3 s), then treat as complete
BOT_SPEAKING --user speech passes the interruption strategy--> INTERRUPT --> USER_SPEAKING
```

### 4.4 Interruption policy

Do not interrupt on backchannels (mm-hm, yeah), coughs, or the bot's own echo. Require a minimum word count or duration before treating speech as a barge-in (start: 2-3 words). Phone lines have little echo. In the browser, keep echoCancellation on and recommend headphones during avatar demos, because speaker leak is the usual cause of the bot interrupting itself.

### 4.5 Silence: four different problems

| Kind | What it is | Handling (start) |
| --- | --- | --- |
| End-of-turn silence | pause after the user speaks | stop\_secs plus Smart Turn |
| User idle | user says nothing after the bot finishes | prompt after 6-8 s (are you still there?), second prompt after another 8 s, hang up after the third |
| Dead air while the bot works | slow LLM or tool call | speak a short filler before slow tools; never leave more than about 2 s without audio |
| Line silence | no inbound audio frames at all (dropped media) | watchdog: after 10-15 s with no input frames, end the call and release the lease |

### 4.6 Latency budget (start)

| Stage | Phone | Avatar |
| --- | --- | --- |
| Network in | 20-60 ms | 20-60 ms |
| VAD and end-of-turn decision | 200-300 ms | 200-300 ms |
| STT final | 100-300 ms (streaming) | 100-300 ms |
| LLM time to first token | 300-600 ms | 300-600 ms |
| TTS time to first audio | 100-300 ms | 100-300 ms |
| Avatar render and lip-sync | - | 200-500 ms |
| Network out | 20-60 ms | 20-60 ms |
| Total | about 0.8-1.4 s | about 1.0-1.9 s |

Streaming at every stage is what makes this work: LLM tokens flow into TTS sentence by sentence, and TTS audio flows out before the LLM has finished.

## 5. Models

| Stage | Current | Alternatives | Notes |
| --- | --- | --- | --- |
| STT | Deepgram nova-2-phonecall (phone), a newer general model for browser | AssemblyAI, Google, Whisper-based streaming | phone audio needs the 8 kHz tuned model |
| LLM | gpt-4o-mini | larger model for hard reasoning, small model for routing, local Ollama for development | pin model versions and keep an eval set |
| TTS | ElevenLabs flash or turbo | Cartesia, Rime | pick by time to first audio, then voice quality |
| Avatar | Simli | HeyGen, Tavus | per-minute billing, cap session length |
| VAD and turn | Silero + Smart Turn v3 | - | run in-process, no network hop |

Cascaded (STT -> LLM -> TTS) versus speech-to-speech (OpenAI Realtime, Gemini Live):

|  | Cascaded | Speech-to-speech |
| --- | --- | --- |
| Latency | good with streaming | usually better |
| Control over tools and guardrails | high, text in the middle | lower |
| Debuggability and transcripts | easy | harder |
| Provider flexibility | swap each stage | single vendor |
| Best for | tool-heavy, regulated, auditable flows | open-ended conversation |

Recommendation: stay cascaded for the calling system, and revisit speech-to-speech for a casual-conversation product.

## 6. AI orchestration layer

### 6.1 Layers inside a worker

```
Transport (Twilio WS / WebRTC)
  -> Speech services (STT, TTS, avatar)
    -> Conversation manager (context, turn policy, interruption policy)
      -> Brain (LLM + tools + handoffs)
        -> Integrations (HTTP APIs, DB, MCP servers, web search)
  side services: Memory (Neo4j via Redis cache), Guardrails, Metrics
```

### 6.2 Intent routing without a graph

Graph-based routing increased hallucinations, so keep Neo4j for caller memory only. Recommended routing, in order of preference:

1. Deterministic guards first: DTMF digits, explicit commands like stop, human, repeat.
2. Routing as tool calls: expose handoff functions (transfer\_to\_billing, book\_appointment) so the same LLM turn both understands and routes. There is no extra model hop, and the schema limits the model to valid destinations.
3. If a separate classifier is unavoidable: a small model with strict JSON schema output (enum of intents plus confidence). Below a confidence threshold, fall back to a clarifying question instead of guessing.

Measure it. Keep 100-300 labelled utterances per intent, track precision and confusion per intent, and count any route outside the allowed enum as a hallucination. Block those at the schema layer.

For multi-step tasks, use a state machine (Pipecat Flows): each node has its own prompt, a small set of functions, and explicit transitions. Fewer tools visible per node means fewer wrong tool calls.

### 6.3 Tool-calling lifecycle

```
user turn -> LLM stream -> function_call(name, args)
  -> validate args (JSON schema / pydantic)
  -> authorize + rate limit (per tenant, per tool)
  -> filler speech if the tool is slow
  -> run handler with a timeout
  -> result_callback(result) -> tool result added to context
  -> LLM continues -> spoken answer
```

| Rule | Detail |
| --- | --- |
| Read vs write | read tools may be cancelled on interruption; write tools must finish or be idempotent |
| Idempotency | every side-effecting call carries an idempotency key (call\_id + turn + tool) stored in Redis with NX and a TTL |
| Confirmation | destructive or costly actions need a spoken confirmation turn before the tool runs |
| Timeouts (start) | search 3 s, CRM or DB reads 2 s, payments 10 s with explicit hold message |
| Result size | truncate tool results to 1-2 KB before they enter context |
| Errors | return structured errors so the LLM can recover out loud instead of going silent |
| Parallelism | parallel reads are fine, serialize writes |
| Circuit breaker | per tool, open after repeated failures, and tell the user plainly |
| Web search | one web\_search tool and let the LLM decide, instead of regex gates plus a classifier |
| MCP | mount MCP servers as tools, allowlist them per tenant, treat their descriptions as untrusted input |

### 6.4 Context management

Put voice rules in the system prompt (short sentences, no markdown, no lists read aloud). Replace the old history trimming with a rolling summary after N turns. Keep a token budget per call, and keep tool results compact.

### 6.5 Memory

- Recall at call start: one Neo4j query keyed by the caller (inbound uses From, outbound uses To), cached in Redis for about 10 minutes, injected as a short block of known facts.
- Write at hang-up: enqueue an extraction job (the extraction model reads the full transcript). Run it asynchronously so hang-up is not blocked, make it idempotent by call\_id, and retry from a dead-letter queue.
- Store each fact with source and confidence. Never let caller speech overwrite verified CRM data.

### 6.6 Guardrails

Callers and web results can both carry prompt injection, so treat both as untrusted. Redact PII before logging. Allowlist tools per tenant. Cap call duration, tool calls per turn, and spend per call. Give the model an end\_call tool for abuse or finished conversations.

## 7. Scaling architecture

### 7.1 Why Python on Lambda is the wrong shape

| Constraint | Effect on a voice call |
| --- | --- |
| 15-minute maximum duration | calls often run longer |
| No inbound long-lived socket in the function (API Gateway WebSocket invokes per message) | the pipeline needs in-process state for the whole call |
| No inbound UDP | rules out WebRTC |
| Cold starts with ONNX models | loading VAD and Smart Turn adds delay to the first turn |
| Billing by wall-clock time while mostly waiting on I/O | expensive for 5-30 minute calls |

Where Lambda still fits: Twilio webhooks (answer, status callbacks), post-call extraction, recording processing. Stateless, short, bursty.

### 7.2 Worker model

Run long-lived containers. Each container runs one process per vCPU, and each process runs several calls. Load VAD and Smart Turn once per process at start-up (prewarm). Starting capacity: 5-10 concurrent phone calls per vCPU and 2-4 per vCPU for avatar calls (video encode). Measure, then adjust.

```
workers_needed = ceil(peak_concurrent_calls / calls_per_worker * 1.3)
```

### 7.3 Admission control and routing

1. The gateway receives the Twilio webhook or the browser offer request.
2. It checks rate limits (section 9).
3. It atomically reserves a slot on the least-loaded worker with free capacity (Redis Lua on a sorted set of worker load).
4. It returns TwiML with the chosen worker's wss address, or the worker address plus a one-time token for WebRTC.
5. The worker confirms the lease when the socket connects, renews it every 5 s (lease TTL 15 s), and releases it at call end.
6. If there is no capacity, answer with a polite busy message, a queue, or a callback. Never accept a call and then drop it.

### 7.4 Autoscaling and drain

Scale on active\_calls divided by capacity (target 60-65%), not CPU. Scale out early before campaigns. Scale in with a drain: mark the worker draining (no new leases), wait for calls to finish, then exit. Fargate caps stopTimeout at 120 seconds, so use ECS on EC2 with task scale-in protection, or EKS with a long terminationGracePeriodSeconds.

### 7.5 The buses (multi-bus setup)

I read multi-bus as separate channels with different delivery guarantees. Keep them separate:

| Channel | Carries | Technology | Delivery |
| --- | --- | --- | --- |
| Media plane | audio, video | direct WebSocket or WebRTC to the worker | real time, no bus |
| Control bus | start, hangup, transfer, drain, config reload | Redis pub/sub or NATS | low latency, at-most-once |
| Event bus | call.started, transcript.final, tool.called, call.ended, metrics | Redis Streams, or Kafka or Kinesis at larger scale | at-least-once, consumer groups, replay |
| Job queue | post-call extraction, recording upload, billing, webhooks to customers | SQS or Redis Streams | retries and dead-letter queue |

Every event carries an envelope: event\_id, type, call\_id, tenant\_id, worker\_id, timestamp, schema\_version, payload. Consumers dedupe on event\_id. Never put audio on any bus.

### 7.6 WebRTC at scale

SmallWebRTC is peer-to-peer between the browser and the worker, so the worker needs reachable UDP, and callers behind strict networks need TURN. That is fine for tens of concurrent calls per box. Beyond that, switch the transport to an SFU (LiveKit or Daily) so the bot joins as a participant and workers need no public UDP. Run coturn per region on an Elastic IP: 3478 (UDP and TCP), 5349 or 443 for TLS (gets through firewalls), plus a relay port range. Issue short-lived HMAC credentials per session.

### 7.7 Multi-region

Pin each call to one region, route callers to the nearest one (Twilio edge locations, Route 53 latency routing), and keep Redis regional because the hot path should not cross regions. Replicate tenant config read-only. Fetch caller memory through an API at call start if Neo4j is not local.

## 8. Where Go fits

Keep the per-call media loop in Python and Pipecat. Move high fan-out, mostly stateless work to Go.

| Component | Language | Why |
| --- | --- | --- |
| Gateway: auth, rate limiting, admission, Twilio webhooks, TwiML | Go | cheap per request, tens of thousands of connections, static binary, fast start (webhooks can also run as Go Lambdas) |
| Dialer and campaign scheduler: outbound pacing, retry windows, DNC checks | Go | many timers and connections, steady CPU |
| Worker registry and scheduler | Go, with Redis Lua | atomic reserve and release |
| Media loop (Pipecat) | Python | VAD, turn logic, interruption bookkeeping and service adapters already exist |
| Post-call jobs | Python | shares extraction prompts and Neo4j code |

Optional step: terminate Twilio Media Streams in Go and forward audio to Python workers over gRPC streaming. This decouples sockets from workers, but adds a hop and more moving parts, so do it only if socket counts or deploy churn become the bottleneck. Rewriting the whole media loop in Go means re-implementing VAD integration, turn detection, interruption handling and provider adapters, so do it only with profiling evidence.

Worker control contract (gRPC):

```
service AgentWorker {
  rpc Reserve(ReserveReq) returns (ReserveResp);   // hold a slot for a call_id
  rpc Drain(DrainReq) returns (DrainResp);         // stop accepting new calls
  rpc Stats(StatsReq) returns (stream WorkerStats); // active, capacity, loop_lag_ms
}
```

## 9. Redis design

The existing Go service uses a shared counter for concurrency and rate limiting. A plain INCR/DECR counter drifts when a worker crashes and never decrements. The designs below fix that with expiring leases and atomic scripts.

### 9.1 Key schema

| Key | Type | Purpose | TTL |
| --- | --- | --- | --- |
| call:{call\_id} | hash | tenant, worker, state, started\_at | 24 h |
| worker:{id} | hash | address, slots, active, draining | 15 s, renewed by heartbeat |
| workers:load | sorted set | score = active / slots | cleaned when heartbeat expires |
| {tenant}:calls | sorted set | concurrency leases, score = lease expiry | members expire logically |
| rl:{tenant}:api | hash | token bucket for API calls | 2x refill time |
| rl:{tenant}:cps | hash | token bucket for call setup rate | 2x refill time |
| rl:provider:{name} | hash | global bucket per provider key | 2x refill time |
| idem:{key} | string | idempotency for tools and webhooks | minutes to hours |
| cache:caller:{hash} | string | cached memory recall | 10 min |
| session:{id} | hash | one-time WebRTC session token | 2 min |
| stream:events | stream | event bus | trimmed by length |

With Redis Cluster, keys used in one script must share a slot. Use hash tags such as {tenant} in the key names.

### 9.2 Algorithms

| Algorithm | Good for | Watch out |
| --- | --- | --- |
| Fixed window | cheap coarse limits | bursts at window edges |
| Sliding window log | exact limits, low volume | memory per request |
| Token bucket | API limits, provider budgets, call setup rate (allows bursts, enforces average) | needs atomic script |
| GCRA | precise smoothing in one key | harder to reason about |
| Concurrency lease | calls alive at once | must expire if the owner dies |

### 9.3 Token bucket (Lua)

```lua
-- KEYS[1] bucket key; ARGV: capacity, refill_per_sec, cost
local cap  = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local d = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(d[1])
local ts = tonumber(d[2])
if tokens == nil then tokens = cap; ts = now end
tokens = math.min(cap, tokens + ((now - ts) / 1000) * rate)
local allowed = 0
if tokens >= cost then tokens = tokens - cost; allowed = 1 end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(cap / rate * 1000) * 2)
return {allowed, math.floor(tokens)}
```

The script reads the Redis server clock, so gateways with skewed clocks cannot cheat the limiter.

### 9.4 Concurrency lease (Lua)

```lua
-- KEYS[1] lease set; ARGV: limit, now_ms, lease_ms, call_id
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[2])
if redis.call('ZCARD', KEYS[1]) < tonumber(ARGV[1]) then
  redis.call('ZADD', KEYS[1], tonumber(ARGV[2]) + tonumber(ARGV[3]), ARGV[4])
  return 1
end
return 0
```

The worker renews its lease with ZADD XX every 5 s and removes the member with ZREM at hang-up. If the worker dies, the lease expires and the slot frees itself.

### 9.5 Calling it from Go

```go
var bucket = redis.NewScript(tokenBucketLua)

func allow(ctx context.Context, rdb *redis.Client, tenant string, cap, rate, cost int) (bool, error) {
    key := fmt.Sprintf(`rl:{%s}:cps`, tenant)
    res, err := bucket.Run(ctx, rdb, []string{key}, cap, rate, cost).Slice()
    if err != nil {
        return false, err
    }
    return res[0].(int64) == 1, nil
}
```

Return HTTP 429 with a Retry-After header when a bucket is empty, and for webhook flows return TwiML that says the line is busy.

### 9.6 Provider budgets

ElevenLabs, Deepgram and the LLM provider each cap concurrency or requests per minute by plan. Put a global token bucket (or a lease set for concurrent streams) in front of each provider key. When it is exhausted: queue for under a second, then switch to a fallback provider, then refuse new calls at admission. Track per-call spend with INCRBYFLOAT and stop the call at the cap.

### 9.7 Failure behavior

Running calls do not touch Redis in the audio path, so a Redis outage does not drop them. When Redis is down: the gateway refuses new calls (fail closed for capacity), and non-critical API limits fall back to a small local limiter (fail open). Use ElastiCache with a replica and automatic failover.

## 10. Reliability

| Failure | Response |
| --- | --- |
| STT, TTS or LLM provider outage | fallback provider via ParallelPipeline or a service switcher, plus timeouts and circuit breakers |
| LLM first token slower than about 3 s | speak a filler, retry on a backup model |
| TTS error | fall back to a second voice or provider, never go silent |
| Avatar service down or slow | continue as voice-only |
| Worker crash | Twilio Redirect to fallback TwiML (apology and callback), and a callback job |
| Redis down | see 9.7 |
| Deploy | drain, never kill |
| Duplicate webhooks | idempotency keys on call\_id |
| Hung call | line-silence watchdog and a maximum call duration |

## 11. Observability

| Metric | Why |
| --- | --- |
| active\_calls, capacity, lease wait | autoscaling and admission health |
| turn latency (user stops to first bot audio), p50 and p95 | the number users feel |
| STT, LLM and TTS time to first byte | find the slow stage (Pipecat metrics) |
| event-loop lag | above about 50 ms means audible glitches, so add processes or move CPU work out |
| interruption rate and false-interruption rate | tune VAD and interruption strategy |
| idle timeouts, silence hang-ups | script or turn problems |
| tool latency and error rate | circuit breaker tuning |
| cost per minute, per tenant | budget enforcement |

Use OpenTelemetry with one trace per call, one span per turn, and child spans per STT, LLM, tool and TTS step. Log with call\_id and tenant\_id, and keep PII out of logs. Store recordings (dual channel from Twilio) and transcripts in S3 with retention rules.

## 12. Security and compliance

- Validate the X-Twilio-Signature on every webhook.
- Use one-time, short-lived session tokens for browsers, API keys stored hashed, secrets in Secrets Manager.
- Keep workers in private subnets, reachable only through the load balancer. TURN credentials are ephemeral.
- Isolate tenants in keys, data and rate limits.
- Check consent and recording rules and outbound-calling rules (do-not-call lists, calling hours) for each country you call.

## 13. AWS reference deployment

```
Route 53
  +-> ALB (HTTPS, WebSocket) -> Gateway (Go, ECS)        -> ElastiCache Redis, RDS Postgres
  +-> NLB (TCP/TLS for Twilio WS)  -> Agent Workers (Python, ECS on EC2 or EKS, private subnets)
  +-> coturn on EC2 + Elastic IP (UDP 3478, TLS 5349/443, relay range)

Post-call: Redis Streams or SQS -> Lambda or worker pool (extraction, recordings) -> Neo4j, S3, Postgres
Observability: CloudWatch + Prometheus/Grafana + OpenTelemetry collector
Secrets: Secrets Manager       Images: ECR       Deploys: rolling with drain
```

Starter sizing: 2 gateway tasks, 3 worker instances with about 4 vCPU each, one Redis primary with a replica, and load test before raising anything.

## 14. Cost model

```
cost_per_minute = telephony + STT + LLM (tokens) + TTS (characters) + avatar (minutes) + infra share
```

Fill in current vendor prices, then set per-call and per-tenant caps. Levers: shorter replies reduce LLM and TTS cost, a flash-class TTS model reduces TTS cost, caching memory recall cuts database calls, and running avatar only when a user asks for it saves the largest line item.

## 15. Migration path from the current README

| Phase | Change |
| --- | --- |
| 0 (today) | one uvicorn process, ngrok, Twilio webhook. Drop --reload for real runs, replace ngrok with a fixed domain |
| 1 | containerize, add Redis worker heartbeat and lease admission, metrics, graceful drain, several workers behind the NLB |
| 2 | Go gateway and dialer, Lua rate limits, event stream and job queue, asynchronous post-call extraction |
| 3 | SFU transport for browser calls, multi-region, provider failover, autoscaling on active\_calls |

Load test plan: scripted callers (aiortc clients playing recorded audio for the browser path, a SIP trunk or Twilio test numbers for phone), ramp until p95 turn latency or event-loop lag breaches its limit, and record calls per vCPU. Add chaos tests: kill a worker mid-call, block a provider, restart Redis.

## 16. Decisions and open questions

Decisions:

1. Media loop stays Python and Pipecat. Control plane moves to Go.
2. Routing happens through handoff tools and a small schema-constrained classifier, never through the graph.
3. Neo4j is used for caller memory only.
4. SmallWebRTC now, SFU when concurrency grows.
5. Calls are pinned to one worker, and capacity is enforced by expiring leases.

Open questions: expected peak concurrent calls, target regions, which countries you call (compliance), and whether avatar calls are a small premium tier or a main product.
