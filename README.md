# FOSS-Live

A compact Rust voice API connecting speech recognition, a tool-capable chat model,
and streaming speech synthesis to an external agent. Production code lives in `src/main.rs`; synthetic regression tests live in
`src/tests.rs`.

This implements an **OpenAI Live client-delegation and Responses function-delegation subset**, not the complete OpenAI
Realtime API or a drop-in replacement for every Realtime client.

## How it works

Audio arrives over WebRTC (Opus) or WebSocket (PCM). Voice activity and optional
decision checks determine turn completion and interruptions. The chat model streams
completed sentences to TTS and can call `delegate_to_agent({"task":"..."})`.
In client mode, your client executes that task with its own agent and sends progress/results back.
In Responses mode, the server runs the delegated model through the configured provider’s
Responses endpoint; your application executes registered functions and returns their results.
This server does not execute shell commands, browse, or control devices itself.

Provider adapters support OpenAI-style chat completions, multipart WAV transcription,
streaming WAV speech output, and an optional decision endpoint. The tested speech
providers are Parakeet and Pocket TTS. Experimental `native_audio_in` sends audio
directly to a compatible multimodal chat model instead of ASR. Enable
`native_audio_transcripts` to run the configured STT provider (Parakeet) in parallel
for input transcript events only; the text is never inserted into Gemma's input or
used for turn decisions. Without that option, native input emits a placeholder. Native audio has
a bounded audio interruption check while the assistant speaks.

## Build and run

Requires Rust 1.92+, Linux, libopus and preferably libopus-dev/pkg-config.

```sh
./check.sh
./check.sh build --release --locked
cp config.example.json config.json
chmod 600 config.json
# Edit config.json: set a strong private API key and your provider endpoints/keys.
LOCAL_LIVE_CONFIG="$PWD/config.json" LOCAL_LIVE_BIND=127.0.0.1:8652 ./target/release/local-live-rust
```

Put an authenticated HTTPS proxy in front for browser use. Keep project credentials
server-side. `./check.sh` runs formatting, Clippy, and synthetic tests; tests open
loopback sockets but need no GPU, real providers, microphone, or credentials.
The script also enforces a conservative 200 KB limit on the main source file.

## Client protocol

See [Building agent tasks from Live conversation events](docs/client-delegation.md)
for transcript handling, contextual agent requests, progress, and recovery.
See [Responses delegation and registered functions](docs/responses-delegation.md)
for the backend tool registration and continuation flow.

```text
Supported protocol (OpenAI Live subset, not full Realtime)
  GET /health
  POST /v1/live/sessions           WebRTC SDP offer -> 201 answer
  WS /v1/live/sessions             session.start, then PCM16LE mono 24 kHz
  GET /v1/live/sessions/{id}       owning project's resource
  DELETE /v1/live/sessions/{id}
  GET /v1/live/sessions/{id}/diagnostics   metadata only, owning project
  WS /v1/live/sessions/{id}/attach server control; max two observers

  Every session endpoint requires Authorization: Bearer <project-key>.
  Session creation takes {session:{...},transport:{type:"webrtc",sdp:"..."}}.
  Model aliases local-live/gpt-live-1 select the local pipeline, never a cloud API.
  Session fields: instructions, input text history, audio format/output voice,
    delegation:{type:"client"} (also null/default) or Responses delegation,
    and optional client.data_channel event allowlists.
  Only the configured voice is accepted. PCM 24k is the internal media format.
  WebRTC negotiates Opus and carries events on the oai-events data channel.

  Commands: session.input_audio.append (WebSocket primary only, base64 "audio"),
    session.input_audio.mute/unmute, session.close, session.update,
    response.item.create and response.create (Responses mode),
    session.thinking.append, session.commentary.append, session.instructions.append.
  Appends carry content, optional delegation_id, and preferably unique event_id.
  A delegation ID must belong to this session. Null means unassociated commentary.
  Every commentary message is independent speakable context, including null
    delegation_id. The model considers it without forced wording or guaranteed
    playback. There is no chunk joining, completion marker or quiescence timer.
    Bridges assemble agent results before sending complete passages; progress is
    an observation added to model context. Thinking appends do not schedule a model
    response or speech. Pending commentary is considered together at the next idle
    point; no quiet-window timer or end marker is needed. Exact commentary duplicates
    are suppressed per delegation and user turn, even with new event IDs.
    Receiving context does not imply task completion. Backend observations supply
    outcomes; the harness does not infer success from an append.
  Server emits session.started, session.input_transcript.delta,
    session.output_transcript.delta, session.delegation.created (includes task),
    session.output_audio.delta (WS PCM), session.output_audio.cleared,
    response.event (Responses mode), session.updated, append acknowledgements, error, session.closed.
  Captions mark transport delivery, not proof a person heard the audio.
  Clients MUST flush their own playback queue on session.output_audio.cleared.
  Data-channel allowlists never widen server-side permissions. Sidebands cannot
    inject microphone audio or start sessions; disconnecting one leaves calls open.
  Sideband subscription is future-only. There is no event replay or automatic
    action retry. Accepted results survive interruptions within a live session,
    NOT process restarts. The executor must persist task outcomes independently.

```

## Boundaries and privacy

- Clients own tool permissions, approvals, task persistence, and cancellation.
- Interrupting speech does not cancel an external action.
- Results survive interruptions within a session, not server restarts.
- Complete validated arguments are required before delegation. There is no
  post-response delegation policing or forced-tool retry.
- Input audio is not saved to disk. Optional conversation logging is disabled
  in the example configuration; enabling it can retain personal text.
- Providers and clients may have their own logging policies.
- Queues, history and provider responses are bounded. Secrets and raw provider
  errors are excluded from application logs.

The Signal/Hermes transport bridge, production configuration, deployment records,
recordings, binaries, and private conversation logs are not included.

## Task results and spoken text

Send independently meaningful text in `session.commentary.append`, with a nullable
`delegation_id` and a unique `event_id`. The existing local bound is 2,000
characters/8,000 bytes per message, with 16,000 bytes of observations per task;
this is not exact enforcement of OpenAI's 500-token limit. The bridge uses an approximate English-sized budget, not exact token counting. This update aligns commentary behavior, not the
entire GPT-Live API surface.

Speech preprocessing removes fenced code, image markup, URL targets/bare URLs,
HTML tags and Markdown formatting. Link labels and ordinary Unicode prose remain.
Commentary is independently usable context, not an output token stream. The voice
model may rephrase, summarize or omit redundant content; acceptance does not
promise verbatim speech or completed playback. Null-delegation commentary follows
the same model-mediated path. Pending messages are grouped in arrival order for one model consideration when idle.
Messages arriving after that snapshot can trigger a later consideration.
Interruptions suppress queued narration while retaining observations in context.
`session.result.append` is no longer supported; no `final` or `chunk_index` is needed.
The legacy `result_summary_chars` configuration is ignored.

The Signal bridge waits for Hermes `run.completed`, then sends completed passages
using `session.commentary.append`. It uses a 2,000 UTF-8-byte budget per passage, roughly 500 tokens for ordinary
English; this is not a guarantee of OpenAI token-limit compliance for other text.
Oversized answers retain the existing bounded, explicitly labeled truncation.

Thinking updates are silent context for later responses. Commentary asks for a
natural update; redundant information may yield silence. Generic timed keepalives
remain bounded for tasks with no backend observations. Appends do not infer task
completion. Prompts do not guarantee useful wording.
`native_interruption_check` defaults on: while speaking, audio with at most 1.2 seconds of voiced input is briefly
transcribed by the same model (1.2-second timeout). Only clear passive phrases such
as “uh-huh” or “keep going” resume playback. Yes/no, substantive or unclear text,
errors and timeout interrupt. This narrow English backchannel list deliberately
favors not missing requests. The temporary transcript is neither stored nor logged. Questions containing `?`, longer speech, and forced turns bypass the
filter. Recognized backchannels resume existing playback; VAD filters brief noise spikes.
New audio invalidates
stale assessments. This is not acoustic echo cancellation or a reliability guarantee.

Metadata logs include generation IDs, finish reasons, first-text/total LLM time,
TTS semaphore/header/first-PCM timing, first audio transport handoff, result decisions
and interruption assessments. Transport handoff does not prove speaker playback.
No microphone audio is persisted; existing optional conversation-text logging and
owner restrictions still apply. No new model, dependency or tool-retry policy.

## Native-audio transcript events

With `native_audio_in` and `native_audio_transcripts` enabled, committed speech is
sent to both the native-audio model and the configured `stt_url`. Parakeet returns
one `session.input_transcript.delta` per accepted turn with `start_ms`/`end_ms`
on the session timeline, rather than token-level streaming partials. Clients
accumulate these standard events; there is no custom transcript-done event.
Input intervals are approximate VAD buffer times, not word alignments. Assistant
transcripts come from synthesized text, with first/last transport delivery times;
Parakeet does not retranscribe assistant audio. Playback on a device is not proven.

Gemma starts immediately and can stream speech while transcription runs. Its final
response processing (including delegation) waits for the transcript event, so a
client can build its request from the transcript. STT has a 12-second request
limit. On failure a recoverable `transcription` error is emitted and generation
continues without a fabricated transcript; transcript-only clients must handle
that missing input explicitly. Committed transcriptions survive barge-in and emit
in input order; closing the session cancels them. Suppressed noise/backchannels
are not transcribed. No WAV/audio is persisted. When existing conversation-text
logging is enabled for the session owner, real input transcripts are now included.

Waiting behavior: timed generic task updates are disabled by default
(`task_update_seconds: 0`). Backend commentary and user status questions still
receive responses. Small talk may continue while work is pending, without
repeated task reminders or duplicate delegation. Operators can explicitly
re-enable the existing timer if needed.
