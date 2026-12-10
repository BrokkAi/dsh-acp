# ACP support

This is the compatibility contract for the Rust ACP frontend running against
the pinned official DSH runtime.

## Version negotiation

- ACP v1 and v2 are supported.
- ACP v2 uses asynchronous `session/prompt` acceptance and `state_update`
  running/idle transitions.
- Unsupported protocol versions follow the Rust SDK router's negotiation and
  error behavior.

## Agent methods

| Method | ACP v1 | ACP v2 | Owner |
|---|---|---|---|
| `initialize` | Yes | Yes | Rust frontend |
| `authenticate` | Yes | Yes | Rust frontend + DSH credential |
| `session/new` | Yes | Yes | Rust projection + DSH session |
| `session/load` | Yes | — | Rust replay + DSH resume |
| `session/resume` | Yes | Yes | Rust projection + DSH resume |
| `session/fork` | Yes | Yes | ACP session/Rust projection |
| `session/list` | Yes | Yes | DSH persistence |
| `session/delete` | Yes | Yes | DSH persistence + ACP projection |
| `session/close` | Yes | Yes | DSH agent disposal |
| `session/prompt` | Yes | Async | DSH SDK runtime |
| `session/cancel` | Yes | Yes | DSH agent cancellation |
| `session/set_mode` | Yes | Config option | DSH plan-mode service |
| `session/set_config_option` | Yes | Yes | DSH model/permission state |
| `session/set_title` | Yes | Yes | DSH title service + ACP projection |
| `session/status` | Yes | Yes | Rust connection state |
| `session/options` | Yes | Yes | ACP projection |

## Updates

- Assistant text and reasoning stream live from DSH's
  `agent/assistant-stream`. A successfully completed, nonempty final reply
  ends with an empty text chunk on the same message ID carrying
  `_meta.jetbrains.air.phase = "final_answer"`; tool commentary and
  interrupted or empty completions receive no such marker.
- Tool calls and results come from DSH session events.
- Todo replacement events become ACP plans.
- DSH title events become `session_info_update`.
- DSH usage events become ACP usage updates.
- DSH turn endings settle v1 prompts and v2 idle state.
- MCP tool failures remain failures of the individual tool call.

## Permissions

DSH policy decides whether an operation needs approval. The runtime plugin
forwards the approval as a reverse request. Rust presents the exact DSH tool
call with one-shot ACP options:

- allow once;
- reject.

Client cancellation is forwarded as cancellation. The write, command, or MCP
operation itself executes only inside DSH.

## MCP

The server accepts ACP stdio and Streamable HTTP MCP declarations. The runtime
plugin mounts each server in the DSH Agent scope and lets DSH discover and call
its tools. Duplicate or invalid declarations fail session setup.

MCP-over-ACP is not currently advertised because the pinned DSH MCP client
accepts stdio and Streamable HTTP transports only.

## Content

- Text and resource-link prompts are supported.
- Raster image prompts are advertised only when the current DSH model route can
  accept images.
- Embedded text resources are supported.
- Audio is not advertised.
- ACP client-owned terminals and filesystem reads are not used for DSH's own
  coding tools; DSH executes those tools inside its configured sandbox.

## Sessions and persistence

DSH owns the durable execution log and model-visible history. Rust owns the ACP
projection required for v1 replay and v2 entity updates. Replay reads the Rust
projection; resume restores the same session ID in DSH and validates the cwd.
`additionalDirectories` are stored in the ACP projection, reported by
`session/list`, and re-registered with the DSH sandbox on open, load, resume,
and fork.

## Steering

`_session/steering` remains available on both ACP versions. An active steering
request is sent to DSH's Agent inbox. The `promptRequired` idle behavior is
preserved for ACP v1.

## Known limitations

- `additionalDirectories` is advertised and supported on session open, load,
  resume, and fork in both protocol versions. Entries are canonicalized to
  physical paths before use; load and resume replace the stored list. Grants
  are runtime-only and re-applied on resume. They widen writes only under the
  `workspace-write` (`ask`) mode: they grant nothing under `deny` (read-only),
  and they do not propagate automatically to DSH-spawned subagents. Native DSH
  `AGENTS.md` discovery stays rooted at the session workspace root, while the
  `dsh-acp` projection also reads `AGENTS.md` from extra roots. Deleting or
  symlink-swapping a granted root mid-session fails subsequent DSH-enforced
  `workspace-write` calls closed with `SANDBOX_INVALID_ROOT`. On Windows, file
  tools honor extra grants while sandboxed bash/pwsh subprocesses do not.
- Provider switching is accepted by the ACP compatibility surface, but deep
  runtime provider reconfiguration remains limited by what the pinned DSH SDK
  profile exposes.
- A client-supplied `systemPrompt` is stored in the ACP projection but not
  injected into DSH's own prompt assembly, which owns the model-visible system
  prompt. `--system-prompt` is applied to the pinned runtime's persona suffix.
- The per-session `network`/`web_fetch` option is recorded for compatibility,
  but the pinned runtime owns web access. Disable it for the whole launch with
  `--disable-web`.
- Prompt suggestions are disabled on the DSH execution path because the pinned
  runtime has no native suggestion service.
- DSH tool events expose generic lifecycle data and text content. Rich
  DSH-specific card metadata is not part of the public DSH session event.
- The pinned runtime remains a developer preview; upgrades require matching
  runtime/plugin changes and the real-DSH integration suite.
