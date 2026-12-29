# Design notes

[Back to the README](../README.md)

## Design decisions

1. **Commit to a provider at the first streamed token.** Before that point a failure falls back
   to the next provider, because the client has seen nothing. After it, switching would mix two
   models' output. A failure after that point ends the stream with an `upstream_stream_error`
   event and `[DONE]`. Trade-off: a long answer that fails late returns an incomplete answer
   instead of a retry.
2. **Reserve the budget before the call, settle after.** The reservation uses the highest
   provider price and an input-token estimate of 3 characters per token. Trade-off: it refuses
   some requests that would have fit (see the weak result above), in exchange for never
   overspending under parallel load.
3. **Single-flight runs as a detached task.** A client that disconnects does not cancel the
   shared upstream call that other callers wait on. Trade-off: an abandoned request still uses
   upstream capacity and budget until it finishes.

## Limits

- The Docker image has not been built or tested yet.
- Ollama: the adapter is tested with a mock transport only. No local model call was made.
- Rate limits and the circuit breaker state live in memory. They apply per process, not across replicas.
- The budget database assumes one gateway process. Startup clears stale reservations, which is
  only correct for one process.
- Prompt logging is off and cannot be turned on. Logs contain only request metadata.
- `/metrics` and `/health` have no authentication. Put them behind your network controls.
- The cache is exact-match only and holds responses in memory per process.
- Streaming deadlines cover the time to the first token only. A stalled stream is cut by the
  per-read provider timeout, not by the request deadline.
- All benchmark upstreams are synthetic. Nothing here measures a real provider, real latency
  distributions, or production traffic.
