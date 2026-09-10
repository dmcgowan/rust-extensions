# Design documents

Proposals and architecture notes. Crate-level documentation lives with each
crate.

| Document | What it covers |
|---|---|
| [../proposal.md](../proposal.md) | The shareable summary. Why a Rust container runtime on the shim protocol, and the two phases that get there. Start here. |
| [architecture.md](architecture.md) | The long form of the proposal, with the full argument and both phases in detail. |
| [daemonless-runtime.md](daemonless-runtime.md) | The design detail: storage model, EROFS, the filesystem abstraction, mount descriptors, and the shim protocol traps. |
| [process-manager-interface.md](process-manager-interface.md) | Proposed public API for `containerd-process-manager`: starting, tracking and recovering out-of-process dependencies. Implemented; the departures are recorded in the gaps document. |
| [phase-1-gaps.md](phase-1-gaps.md) | What implementing phase 1 turned up: what needs a decision, what needs upstream, and what privilege the stack still requires. |

Read them in that order. `proposal.md` stands on its own; the rest answer "how"
once you accept the "why".

[infographics/](infographics) holds text-to-image briefs for the two diagrams in
`proposal.md`, one per phase. They are prompts, not design specifications — the
Mermaid diagrams remain the precise version. The two are written as a pair:
phase 2 is phase 1 with the daemon removed, and the briefs are meant to make
that legible without reading a word.

## Status

`proposal.md`, `architecture.md` and `daemonless-runtime.md` are proposals.
`process-manager-interface.md` has been implemented, and `phase-1-gaps.md` records
what that turned up.

If a document and the code contradict each other, the code is right and the
document should be fixed.
