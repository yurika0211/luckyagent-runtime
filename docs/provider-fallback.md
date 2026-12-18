# Provider fallback

A fallback chain tries configured models in order. Each node is identified by
provider name, model, endpoint and a short credential hash. Logs print those
four fields and never print the credential itself.

## OpenAI protocol selection

Set `models.endpoints.chat.protocol: auto` (or `protocol: auto` on an OpenAI-compatible
fallback node) to try Responses on the first request. A clear rejection of the
Responses endpoint retries that request through Chat Completions. The provider
instance remembers the choice for later streaming and non-streaming calls. A
provider rebuilt with a new configuration starts selection again.

Model errors, timeouts, and empty replies use the existing error and recovery
paths. Once a stream starts, the provider will not replay it on another protocol.
An unset `protocol` uses Chat Completions. Explicit `responses` or
`chat_completions` pins the protocol.

## Thinking effort

`reasoning_effort: none` is sent as configured. It is only valid on endpoints
that allow thinking to be turned off. When Chat Completions or Responses
returns HTTP 400 `does not support disabling thinking`, that request is sent
once more with `low`, and the endpoint and model are remembered for the life
of the process so later `none` requests go out as `low` without the failed
first attempt. The memory is not saved to disk; a restart tries `none` again.
Only `none` is changed. `minimal`, `low` and higher efforts are sent as
configured, and a rejection of them is returned as the API error. Other 400s
do not change the effort setting. An unset effort is omitted.

## Model errors

`model_not_found`, `model not found`, HTTP 404 and
`not supported by any configured account` cool down that model for 30 minutes.
The same provider's other models stay available. After the cooldown the chain
allows one probe. Success clears the cooldown. Another model error starts it
again. The node is not closed for the life of the process.

## Shared endpoints

When a later node uses the same non-empty endpoint and credential, network, TLS
and 429 errors stay on the current node. They do not switch models. A node
without an endpoint stays independent. A model-level error still switches to a
node with a different model.

Nodes with different endpoints remain independent. Three consecutive site-wide
failures cool that node for five minutes.

## Circuit breaker

The configured circuit breaker is installed on each node. It counts that node's
failures and does not wrap the whole chain. A fallback failure therefore does
not block the next probe of another node. A chain that is already cooling a
model does not add a second chain-level penalty.

## Health

`health.FallbackCheck` reads `FallbackChain.Status`. Hosts register it on the
readiness and detail health checker. The existing check result has no detail
object, so the node list is reported in the check error text: index, provider,
model, endpoint, credential hash, cooldown and circuit state. Liveness stays a
process check. A missing chain is degraded. Every node cooling or open is
unhealthy. One available node is degraded while another node is cooling.
