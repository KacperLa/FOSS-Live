# Responses delegation and application functions

FOSS-Live now supports a bounded GPT-Live Responses-delegation flow in addition
to its existing client-delegation mode. This is not full GPT-Live parity.

## Register tools

Supply this `session` in WebRTC session creation or a WebSocket `session.start`:

```json
{
  "model": "gpt-live-1",
  "delegation": {
    "type": "responses",
    "responses": {
      "model": "your-configured-model",
      "instructions": "Use end_call when the caller asks to hang up. After confirmation, say a brief goodbye.",
      "tools": [{
        "type": "function",
        "name": "end_call",
        "description": "Request that the application ends this call.",
        "parameters": {
          "type": "object",
          "properties": {},
          "additionalProperties": false
        },
        "strict": true
      }],
      "tool_choice": "auto",
      "parallel_tool_calls": false,
      "max_output_tokens": 384
    }
  }
}
```

The backend model must equal the authenticated owner's configured `llm_model`.
The backend URL is that owner's `llm_url`, changing `/chat/completions` to
`/responses`; the same owner-specific provider key is used. The provider must
implement streaming Responses. The deployed local Gemma provider supports this;
other providers must be checked before enabling this mode. There is no arbitrary
model registry, client-supplied URL or credential forwarding to a different host.
Gemma remains the voice model and receives native audio when configured. The
backend receives conversation text, including the parallel input transcripts,
and the voice model's delegated request. It never receives microphone audio.

`model`, `instructions`, function `tools`, `tool_choice`, `parallel_tool_calls`,
`max_output_tokens`, `reasoning`, and `text` are accepted in the Responses settings.
Provider support still controls reasoning and output-format options.

## Handle calls and results

1. Listen for `session.delegation.created`. Its `delegation.target` is `responses`
   and its delegation object contains the first `response_id`.
2. Dispatch `response.event` using its nested `event.type`; retain the outer
   `delegation_id`. Read complete function calls from
   `response.output_item.done`, not from argument deltas or `response.completed`.
3. Validate permissions and arguments in your application, execute the function,
   and return a `function_call_output` for each pending call:

```json
{
  "type": "response.item.create",
  "event_id": "result-1",
  "item": {
    "type": "function_call_output",
    "call_id": "CALL_ID_FROM_THE_FUNCTION_ITEM",
    "output": "{\"status\":\"confirmed\"}"
  }
}
```

4. After returning all pending outputs, explicitly resume:

```json
{"type":"response.create","event_id":"continue-1"}
```

Appending a result alone does not resume the backend. Missing results, foreign
call IDs and duplicate results are rejected. A repeated accepted event with the
same event ID and body is idempotent. Continuation can arrive before the upstream
response finishes; it runs once after completion, provided all calls have outputs.
If more calls arrive after that continuation request, supply their outputs and
request continuation again. `response.create` takes no standalone Responses body.
When there is no active backend run, it starts a response from current context.

Completed backend message text becomes a voice-context observation for natural
spoken delivery. Function arguments and reasoning are not read aloud. Backend
completion is not proof of audio playback or a real-world action succeeding.
Lifecycle snapshots are normalized to `output: []`, `tools: []`, null instructions,
and no `input`; collect the individual output-item events instead.

## Updates and closing

`session.update` can change voice instructions and patch
`session.delegation.responses`. Omitted settings are preserved; tool arrays replace
the old array. Updates affect subsequent backend requests, not the already-running
request. Switching delegation mode requires a new session.

For an `end_call` function, the application owns when to hang up. It can acknowledge
the function, request continuation, wait for goodbye playback to drain, then send
`session.close`. Wait for `session.closed` (`reason: close_requested`) before
releasing the transport. Registering that tool does not itself disconnect anything;
FOSS-Live does not add an `end_call` protocol event or a built-in tool executor.

## Current limits and differences

- Custom JSON function tools and string `function_call_output` results are supported.
  Hosted search, MCP, computer tools, custom freeform tools, approval events and
  tool discovery are not implemented. Unsupported tool types are rejected.
- Configuration validation is synchronous; there is no deferred
  `responses_validation_failed` event after accepting an invalid update.
- Backend requests are serialized per session. Each call/result belongs to its
  session. Voice interruption does not cancel backend actions, and requests are
  never automatically retried. Backend work is not durable across restarts.
- Explicit close stops outstanding local workers, including upstream response
  streams. It does not guarantee cancellation of actions already executed by the
  application. Full OpenAI graceful draining, response cancellation controls,
  SIP hangup, session forks, storage and usage accounting are not implemented.
- At most 32 registered functions and 32 session tasks; function results are
  bounded to 64 KB each. Backend request history is bounded to 512 KB and output
  streams to 2 MB. Provider timeouts remain bounded. Large final text observations
  are capped at 8,000 characters; full output remains available in response events.
- Existing client-delegation sessions remain the default. Their historical `task`
  convenience field is unchanged; clients should use transcript context as
  described in the client-delegation guide.

Verified with synthetic tool-result/continuation tests and a real local Gemma
native-audio request, including a simulated `end_call` function, PocketTTS audio,
and standard session closure. No actual phone call or external action was performed.

Official reference: [Delegation and tools in GPT-Live](https://developers.openai.com/api/docs/guides/live-delegation).
