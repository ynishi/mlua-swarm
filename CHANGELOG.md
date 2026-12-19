# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.32.2](https://github.com/ynishi/mlua-swarm/compare/v0.32.1...v0.32.2) - 2026-12-19

### Other

- *(release)* build the Apple Silicon binary on macos-15
- *(deps)* move to rusqlite 0.43 and agent-block 0.44
- update Cargo.toml dependencies

## [0.32.1](https://github.com/ynishi/mlua-swarm/compare/v0.32.0...v0.32.1) - 2026-10-19

### Added

- *(cli)* bundle a stage-by-stage build sample driven by CLI steps

## [0.32.0](https://github.com/ynishi/mlua-swarm/compare/v0.31.0...v0.32.0) - 2026-10-19

### Added

- *(engine)* cap how many steps of an agent run at once with `max_concurrency`

## [0.31.0](https://github.com/ynishi/mlua-swarm/compare/v0.30.0...v0.31.0) - 2026-10-18

### Added

- *(engine)* give a Subprocess template a per-attempt `timeout_ms`

## [0.30.0](https://github.com/ynishi/mlua-swarm/compare/v0.29.0...v0.30.0) - 2026-10-18

### Added

- [**breaking**] move to agent-block 0.42 and mlua-flow-ir 0.4, read legacy `assign` nodes as `let`
- *(cli)* let an `agent-block` agent name its block through `meta.ctx.block`

### Other

- Merge pull request #106 from ynishi/feat/agent-block-0.42

## [0.29.0](https://github.com/ynishi/mlua-swarm/compare/v0.28.1...v0.29.0) - 2026-09-05

### Added

- *(cli)* make `--strict-embed` emit the embedded Blueprint, with declared kinds and provenance
- *(cli)* resolve blocks under `$MSE_HOME/blocks` when `MSE_BLOCKS_DIR` is unset
- *(cli)* run `agent-block` steps on the caller's host from mse mcp

### Fixed

- *(cli)* build every request URL through `Endpoint`, never by string
- *(cli)* report `blueprint_file.bytes` as the size written to disk

### Other

- *(cli)* isolate agent-block SQLite state in the block runner tests

## [0.28.1](https://github.com/ynishi/mlua-swarm/compare/v0.28.0...v0.28.1) - 2026-09-04

### Added

- *(cli)* read a run's ctx back through the MCP, by branch
- *(cli)* add an mse_http escape hatch, and unify the operator base (GH #103 layer 2)

### Fixed

- *(cli)* write a run's ctx to a file instead of trimming it to fit
- *(cli)* trim at the depth the bytes are, and size the caps from a measurement
- *(cli)* trim an oversized run ctx by key instead of returning all of it
- *(cli)* cap mse_http's body, and stop calling two things url
- *(cli)* keep our diagnosis out of the server's self_report, and pin descriptions to the response
- *(cli)* give server_status the doctor's endpoint and supervision shape
- *(cli)* separate host reachability from server availability in the probe
- *(cli)* stop reporting a reachable server as down
- *(cli)* say which URL the health probe used (GH #103 layer 3)
- *(cli)* resolve the server endpoint in one place (GH #103 layer 1)

### Other

- *(cli)* say what bind now accepts, and check that it says it
- *(cli)* split the doctor snapshot into endpoint / server / supervision

## [0.28.0](https://github.com/ynishi/mlua-swarm/compare/v0.27.0...v0.28.0) - 2026-09-03

### Added

- *(cli)* Fly.io single-machine deployment recipe + env fallbacks (GH #101 Layer 3)
- *(server)* L0 perimeter access-token gate + client pass-through (GH #101)

### Fixed

- *(cli)* wss TLS backend + Fly deploy driver + build context hygiene (GH #101)

## [0.27.0](https://github.com/ynishi/mlua-swarm/compare/v0.26.0...v0.27.0) - 2026-08-27

### Fixed

- *(deps)* [**breaking**] bump agent-block to 0.33.0 so https:// MCP endpoints connect (GH #99)

### Other

- update Cargo.lock dependencies

## [0.26.0](https://github.com/ynishi/mlua-swarm/compare/v0.25.0...v0.26.0) - 2026-08-14

### Added

- *(server)* [**breaking**] give the 24h session horizon a schedule, and scheduled work a home

### Fixed

- *(server)* [**breaking**] close the follow-ups v0.25.0's operator work left open
- *(engine)* say when a launch-declared backend has gone missing
- *(cli)* stop baking the install-time $PWD into the LaunchAgent (GH #97)
- *(server)* return a Run to where it was when dispatch fails past the flip

## [0.25.0](https://github.com/ynishi/mlua-swarm/compare/v0.24.0...v0.25.0) - 2026-08-10

### Added

- *(server)* [**breaking**] stop claiming a name at join, and take the seat instead
- *(server)* [**breaking**] give a driver the material to tell its own work apart
- *(server)* [**breaking**] let a Run's seat be taken over, and released when its holder is gone
- *(engine)* [**breaking**] resolve a Run's operator per dispatch instead of baking it
- *(engine)* [**breaking**] make the worker-token TTL configurable
- *(server)* persist operator login sessions across restart
- *(mcp)* let the reader the lists were written for actually read them

### Fixed

- *(engine)* stop expiring operator tokens
- *(server)* park operator sends across a disconnect instead of failing them
- *(mcp)* re-establish the operator WS instead of reporting a timeout

### Other

- *(schema)* [**breaking**] give the operator role alias one type
- *(server)* say at the route what its operator bearer is worth
- *(server)* correct the disconnect docs the park change invalidated
- Merge branch 'topic/operator-session-lifecycle' into main
- *(serve)* [**breaking**] drop the periodic stale-run sweeper

## [0.24.0](https://github.com/ynishi/mlua-swarm/compare/v0.23.1...v0.24.0) - 2026-08-06

### Added

- *(enhance)* let EnhanceSetting swap the patch-spawner agent

### Fixed

- *(engine)* fold JSON a model wrapped in a markdown fence
- *(enhance)* stop the default patch-spawner pointing at a missing script

### Other

- *(mcp)* add the enhance-flow guide

## [0.23.1](https://github.com/ynishi/mlua-swarm/compare/v0.23.0...v0.23.1) - 2026-08-05

### Added

- *(plugin)* ship mse Claude Code plugin bundle (GH #30)

### Fixed

- *(trace)* accept partial token-usage reports instead of dropping the whole stats object

### Other

- *(cli)* bind blueprint-authoring guide tables to fixtures (GH #38)

## [0.23.0](https://github.com/ynishi/mlua-swarm/compare/v0.22.0...v0.23.0) - 2026-08-01

### Fixed

- *(engine)* make the R4 max-hold panic opt-in via EngineCfg.max_hold_panic

### Other

- add docs.rs metadata to dsl / compile / cli crates

## [0.22.0](https://github.com/ynishi/mlua-swarm/compare/v0.21.0...v0.22.0) - 2026-08-01

### Added

- *(compile)* agent.md frontmatter `lints:` authoring + per-agent compile-stage verdict gate
- *(engine)* metadata.lints drives the compile-stage verdict-value-unhandled gate; document lint control
- *(schema, diag)* author-declared lint levels — LintSetting wire types + layered suppression resolver
- *(mcp)* bp_doctor honors declared lint levels with visible suppression
- *(mcp,server)* report the running build version and flag cross-process drift

## [0.21.0](https://github.com/ynishi/mlua-swarm/compare/v0.20.0...v0.21.0) - 2026-07-31

### Added

- *(engine)* [**breaking**] fold JSON container worker output as structured values by default

### Fixed

- *(server,mcp)* spawn sync launch drivers so client disconnect no longer drops the run

## [0.20.0](https://github.com/ynishi/mlua-swarm/compare/v0.19.0...v0.20.0) - 2026-07-30

### Added

- *(step-naming,mcp)* drop ambiguous nesting-root aliases and close the worker stats gap
- *(serve,worker)* stale-run sweeper, agent_block declared model, engine max_hold_ms config
- *(operator)* run-scoped operator pin — launch binds the spawn route to a session
- *(bp_dsl)* fanout stages in B.pipeline
- *(bp_dsl)* warn when B.pipeline halt_on has no gating stage
- *(worker)* opt-in structured JSON submit via `submit_format` meta

### Fixed

- *(engine)* downgrade the R4 max-hold guard to a warning in release builds
- correct fanout lane semantics, publish the run-stats endpoints, and fix the LaunchAgent PATH
- *(bp)* scaffold fanout lanes write $.lane.<checker> instead of a shared $.branch_out

## [0.19.0](https://github.com/ynishi/mlua-swarm/compare/v0.18.0...v0.19.0) - 2026-07-30

### Added

- *(bp_doctor)* flag the fully-dead verdict gate separately from per-value noise
- *(context)* deliver Blueprint-declared agent ctx to in-process workers
- *(agent-block)* both verdict channels + task_metadata via SDK extra_globals

### Fixed

- *(worker)* fold an in-process worker's staged parts into the BP chain
- *(verdict)* give the contract rejection a reader, at both ends
- *(agent-block)* register the AgentBlock spawner on the default paths

### Other

- *(agent-block)* isolate SQLite state to :memory: and poll the audit marker
- use neutral role names in fixtures instead of real agent names
- *(context)* one in-process seam for task context, and deliver task_metadata to Lua
- *(agent-block)* e2e the Pure-Lua ScriptBasedAgent dispatch lane
- *(guides)* give worker-io-contract its in-process half

## [0.18.0](https://github.com/ynishi/mlua-swarm/compare/v0.17.0...v0.18.0) - 2026-07-25

### Added

- server-side POST /v1/runs/:id/cancel + RunStatus::Cancelled
- operator-proxied ack stats + worker-endpoint injection opt-in + trace kind wiring
- per-step run stats + RunTrace rail (issue: run stats/trace 統合)
- *(server)* wire LongHoldMiddleware via long_hold_warn_ms config
- *(mcp)* swarm_run gains ttl_secs — detach-path lifetime knob

### Fixed

- *(run-stats)* OperatorSpawner fold records ack stats + operator kind
- *(run-stats)* every StepEntry always carries worker_kind + attempt
- rekick operator pin + interrupted-run recovery/shutdown hardening

### Other

- *(fmt)* apply rustfmt across 6 drifted files

## [0.17.0](https://github.com/ynishi/mlua-swarm/compare/v0.16.0...v0.17.0) - 2026-07-24

### Added

- SubprocessDef declarative CLI invocation templates for headless workers (GH #83)
- unified Clippy-style Diagnostic model + LintDecl registry (GH #79)
- unify recovery contract for archived BPs + operator sessions (GH #81)
- context_policy_lint bp_doctor family + strict-embed layers guide (GH #78)
- F.fanout DSL builder + bp new fanout template + bundled sample (GH #82)

### Fixed

- register mlua-swarm-dsl / mlua-swarm-compile with release-plz version_group (lockstep bump to 0.16.0)
- projection_root_seed_missing message names alternate root deterministically (GH #78)

### Other

- add mse://guides/bp-lifecycle guide + lifecycle cross-links (GH #80)

## [0.16.0](https://github.com/ynishi/mlua-swarm/compare/v0.15.0...v0.16.0) - 2026-07-23

### Added

- add DispatchOutcome::Skip tier + BP DSL skip_on sugar + structural FlowEval error (GH #76)

## [0.15.0](https://github.com/ynishi/mlua-swarm/compare/v0.14.1...v0.15.0) - 2026-07-23

### Added

- keep legacy replay keys for backfilled run snapshots
- mark run snapshot origin for backfilled bindings
- carry binding request identity into spawn frames
- make binding attestation optional behind strict gate
- validate run snapshots and gate legacy bindings
- add cross-platform operator provider
- explain run-scoped agent bindings
- attest operator capabilities at join
- add execution binding provider interface
- bind immutable agent snapshots at launch
- expose blueprint binding requirements endpoint
- add binding_lint family to bp_doctor

### Other

- ignore .codex dotdir and AGENTS.md
- neutralize internal convention tokens in public surfaces
- document optional manifests and strict binding mode
- align bp build fixtures with runner-form migration

## [0.14.1](https://github.com/ynishi/mlua-swarm/compare/v0.14.0...v0.14.1) - 2026-07-20

### Fixed

- *(server)* pre-compile-check rerun-from + distinct 422 on consumed replay log — GH #71 Layer A

## [0.14.0](https://github.com/ynishi/mlua-swarm/compare/v0.13.0...v0.14.0) - 2026-07-19

### Added

- *(server)* add POST /v1/runs/:id/rerun-from — GH #71 Layer A

### Other

- *(cli)* explain Operator naming glue in guide + all bp scaffolds

## [0.13.0](https://github.com/ynishi/mlua-swarm/compare/v0.12.3...v0.13.0) - 2026-07-19

### Added

- *(cli)* expand `mse server` to full launchd lifecycle family (GH #69, part 2)
- *(cli)* add `--strict-embed` to `mse bp build`
- *(server)* add `blueprint_strict_embed` config + include-cascade fix hint on register
- *(cli)* add `mse server <subcmd>` skeleton + relocate launchd module (GH #69, part 1)
- *(cli)* bundle bp-review sample agent (issue 86d97e6b)
- *(cli)* bundle sample agents/*.md + tier-6 default + ref-paths guide
- *(cli)* add `mse bp lint` subcommand + LintReport::Warn variant

### Fixed

- *(cli)* gate macOS-only server helpers behind `cfg(target_os = "macos")` for CI
- *(cli)* recognise macOS 15 launchctl error 5 EIO on already-loaded bootstrap (GH #69 follow-up)
- *(dsl)* invert B.pipeline verdict-gate default to opt-in (bafe47d4)
- *(cli)* surface cancel_requested on swarm_status after cancel

### Other

- *(cli)* retire shell installer + bundle `mse://guides/server-management` (GH #69, part 4)
- *(mse)* split linker into mlua-swarm-dsl / mlua-swarm-compile crates + include cascade
- *(schema)* sync Blueprint doctest literals with `blueprint_ref_includes`
- *(cli)* scrub internal ST / subtask literals from server rustdoc (GH #69 audience sweep)
- *(cli)* apply `cargo fmt` to server subcommand modules
- *(cli)* thin MCP forwarders + add `mlua_swarm_server_{bootstrap,install,uninstall}` (GH #69, part 3)
- update
- *(cli)* document $agent_md loader frontmatter parsing

## [0.12.3](https://github.com/ynishi/mlua-swarm/compare/v0.12.2...v0.12.3) - 2026-07-18

### Added

- *(dsl)* add opt-in `chain = true` to B.pipeline sugar (GH #65)

### Fixed

- *(cli)* restore #[test] on pipeline_template_documents_init_ctx_seeding

### Other

- Merge branch 'fix/gh-67-swarm-status-stale'
- Merge branch 'fix/gh-66-scaffold-operator-kind'
- Merge branch 'fix/gh-65-pipeline-chain-option'

## [0.12.2](https://github.com/ynishi/mlua-swarm/compare/v0.12.1...v0.12.2) - 2026-07-18

### Added

- *(cli)* add fix_hint payload to compile-lint failures (GH #62 Axis B.1)
- *(cli)* add mse bp new scaffolding CLI + bp_new MCP tool (GH #62 Axis A)
- *(cli)* front-load worker_binding into bp_build compile-lint + bp_doctor family (GH #61)
- *(cli)* add bp_build MCP tool for direct .bp.lua registration

### Fixed

- *(dsl)* default `halted_at` in B.pipeline so verdict-less pipelines compile

## [0.12.1](https://github.com/ynishi/mlua-swarm/compare/v0.12.0...v0.12.1) - 2026-07-17

### Added

- *(bp_doctor)* add tool_lint + output_contract_lint families (GH #45)

### Other

- *(serve)* lock in operator-session non-persistence across restart
- strip internal subtask/ST narrative from public code doc
- *(mcp-resources)* surface GET /v1/worker/prompt schema (WorkerPayload)

## [0.12.0](https://github.com/ynishi/mlua-swarm/compare/v0.11.0...v0.12.0) - 2026-07-17

### Added

- *(serve,tests)* boot resumable-log classification + in-process E2E for restart-crossing resume
- *(replay)* wire server / CLI / resume endpoint over Ctx-snapshot replay Core
- *(store)* add Ctx-snapshot replay Core primitive

### Fixed

- *(store)* auto-migrate legacy SqliteReplayStore schema on open

### Other

- *(dispatch)* route EngineDispatcher through replay-aware dispatch_attempt_with_run_ctx
- *(mcp-resources)* bundle the replay & resume wire narrative

### Added

- *(store)* add Ctx-snapshot replay Core primitive (`store::replay` module with `ReplayStore` trait, `InMemoryReplayStore`, `SqliteReplayStore`, and `ReplayCursor`) plus `Engine::dispatch_attempt_with_run_ctx` for deterministic step-level replay of a `Ctx` across a fresh engine
- *(store)* extend `RunContext` with opt-in `replay_store` / `replay_cursor` fields

### Changed

- *(store)* `SqliteReplayStore::open` now auto-migrates the `replay_log` schema on open, tracked by `PRAGMA user_version`. Existing `~/.mse/store/replay.sqlite` files created by mse `< v0.11.0` have their legacy `replay_log` table dropped and recreated in the current shape (two-column split with `ctx_snapshot_json` + `step_output_json`). Legacy entries carry no Ctx snapshot and cannot be replayed against the current wire, so the loss is safe. Files written by a newer schema version are rejected instead of being silently mangled

## [0.11.0](https://github.com/ynishi/mlua-swarm/compare/v0.10.0...v0.11.0) - 2026-07-16

### Added

- *(compiler)* add VerdictValueUnhandled reverse-direction lint (GH #50 follow-up)
- materialize staged named parts to ctx files at submit time
- reject strict launches with no resolvable root before dispatch
- add check_policy 3-tier cascade for pre-dispatch validation
- *(engine)* add CheckPolicy for submit-time projection sink fail-loud opt-in
- *(server)* wire CheckPolicy through config file + CLI flag + doctor
- *(dsl)* authoring enablers + generalized equivalence fixtures (GH #54)

### Other

- document the worker I/O contract (fetch IN, path-free tool-call OUT)
- fix pre-existing rustfmt drift in cli resources and dsl_node_parity test
- *(cli)* bundle DSL authoring guide + .bp.lua samples as MCP resources

## [0.10.0](https://github.com/ynishi/mlua-swarm/compare/v0.9.2...v0.10.0) - 2026-07-14

### Added

- *(cli)* flow/bp Lua authoring DSL + `mse bp build` subcommand
- verdict contract enforcement completeness — completion-time check on all submit routes (GH #51)
- verdict contract — per-agent verdict declaration enforced at compile and submit (GH #50)
- WorkerModel schema — Runner enum, runners registry, resolve cascade (GH #46 Milestone 2)

### Other

- Merge branch 'origin/main' into main
- Merge branch 'topic/verdict-enforcement-completeness' into main
- *(bp)* document canonical verdict-return patterns for BP flow

## [0.9.2](https://github.com/ynishi/mlua-swarm/compare/v0.9.1...v0.9.2) - 2026-07-12

### Added

- bp_explain_agent — dry-run explain of BP agent materialization
- bp_explain_agents batch + tool_drift wrapper_only 2-tier split
- *(server)* @file:<abs-path> submit sentinel + per-step opt-in (GH #42 + GH #43)

### Fixed

- bp_explain_agent contract allow-list uses full MCP tool identifiers

## [0.9.1](https://github.com/ynishi/mlua-swarm/compare/v0.9.0...v0.9.1) - 2026-07-11

### Other

- bump mlua-flow-ir 0.1.2 -> 0.2.0

## [0.9.0](https://github.com/ynishi/mlua-swarm/compare/v0.8.0...v0.9.0) - 2026-07-10

### Added

- worker degradation reporting + sync-launch timeout bump (GH #32, GH #39)
- named multi-part worker output on the Blueprint chain ([#36](https://github.com/ynishi/mlua-swarm/pull/36))
- RunStatus::Interrupted + boot-time recovery sweep (issue #35 ST2)
- system_ref resolution in mse_worker_fetch + bp_doctor delivery note (GH #31)
- *(server)* add /v1/worker/prompt/system and /v1/agents/:name/render-size routes
- *(core,server)* Subtask 1 — SystemRef wire shape + Engine threshold branch (GH #31)
- *(schema,core,server,cli)* Blueprint-declared after-run audit hooks (GH #34)
- detach the flow-eval driver from the sync launch request ([#37](https://github.com/ynishi/mlua-swarm/pull/37))
- add lifecycle occupancy guard to restart/shutdown MCP tools
- persist-by-default Task/Run stores + --ephemeral opt-out (#35 ST1)

### Fixed

- apply GH #33 sync-hang guards to task_rekick (issue #35 ST3)
- *(server,cli)* fail loud on sync task launch instead of hanging (GH #33)

### Other

- expand rustdoc/guide for audit middleware and Worker axis
- document GH #35 restart-resilience feature set

## [0.8.0](https://github.com/ynishi/mlua-swarm/compare/v0.7.0...v0.8.0) - 2026-07-09

### Added

- *(schema,core,server,cli)* single projection-placement resolver with configurable materialize location (GH #27)
- *(schema,core,server,cli)* unify step-output naming via Blueprint-declared projection names (GH #23)
- *(cli)* add bp_doctor MCP tool + agent-md authoring guide (GH #28)

## [0.7.0](https://github.com/ynishi/mlua-swarm/compare/v0.6.0...v0.7.0) - 2026-07-09

### Added

- *(schema,core,server,cli)* ContextPolicy-driven step OUTPUT projection supply
- *(mcp)* expose MCP tool inputSchemas as `mse://api/mcp-tools`

### Fixed

- *(mcp)* pin schemars type on init_ctx / mse_ack.value (GH #24)

## [0.6.0](https://github.com/ynishi/mlua-swarm/compare/v0.5.0...v0.6.0) - 2026-07-08

### Added

- *(schema,core)* BP-level declarative context supply tiers (BP-global / Agent / Step) via AgentContextView
- *(core,server,cli)* unify task-level context exposure via AgentContextView (Contract C)
- *(schema,mcp)* schemars JsonSchema derives + mse://api/http-endpoints resource
- *(server,service)* per-Run init_ctx override + 3-layer merge chain + TaskRecord.task_input_spec persistence
- *(schema,service)* Blueprint.default_init_ctx with BP -> Task merge chain
- *(operator-ws,agent-block)* splice task-level project_root/work_dir into Direction and priority chain
- *(middleware)* add TaskInputMiddleware for Task-level context injection
- *(compiler)* kind=lua reachable on the default registry via inline spec.source

### Other

- TaskInputMiddleware reads sibling fields directly, drop ST1 init_ctx fold-back
- thread TaskSpec.initial_directive Value end-to-end, render at consumer boundaries only
- *(server)* rename FlowTasksReq to TaskLaunchRequest and split init_ctx roles
- *(mcp)* publish mse://guides/operator-execution-model resource

## [0.5.0](https://github.com/ynishi/mlua-swarm/compare/v0.4.1...v0.5.0) - 2026-07-07

### Added

- *(engine)* propagate run_id through dispatch and record step entries
- *(store)* add TaskStore and RunStore (inmemory + sqlite)
- *(server)* persist tasks/runs and expose GET drill-down routes
- *(mcp)* auto-resolve worker route from worker_handle in worker tools
- *(mcp)* add mse_worker_fetch / mse_worker_submit worker HTTP tools
- *(mcp)* adopt typed run/task ids and expose step trace in swarm_status

### Fixed

- *(worker)* surface WorkerId in the spawn trace log
- *(ids)* unify the operator sid on the SessionId shape (S-<hex>)

### Other

- *(ids)* [**breaking**] prefix-validated ID newtypes, token fingerprint keys, BlueprintId convergence
- *(types)* [**breaking**] rename per-step TaskId to StepId; add TaskId/RunId newtypes
- apply cargo fmt to pre-existing drift in cli/server sources
- *(mcp)* add the mse://guides/id-lifecycle canonical ID inventory
- *(mcp)* document the ID hierarchy and run-trace drill-down

## [0.4.1](https://github.com/ynishi/mlua-swarm/compare/v0.4.0...v0.4.1) - 2026-07-06

### Other

- backfill v0.4.0 CHANGELOG + wire changelog_include for unified changelog

## [0.4.0](https://github.com/ynishi/mlua-swarm/compare/v0.3.0...v0.4.0) - 2026-07-06

### Added

- *(mcp)* unify `swarm_run` blueprint under `BlueprintSelector` (inline | id | file)
- *(mcp)* add `spawn_halt` verb to `mse_ack` for controlled halt
- *(server)* render actual server bind into Spawn directive `base_url`

### Fixed

- *(compiler)* make worker_binding message actionable on both paths + guide

### Other

- *(docs)* lock blueprint-authoring guide field names against flow-ir schema

### Changelog notes

The three `Added` entries and the `Other` entry above were added
retroactively (shipping in the v0.4.1 release train). release-plz
auto-generated the v0.4.0 entry with only the `Fixed` line because
those four commits only touched files under `crates/*/`, and the
per-package `changelog_update` flag was only enabled on the root
crate. The same follow-up also wires `changelog_include` on the root
package so future releases produce a unified CHANGELOG covering all
four crates in the lockstep `version_group = "mse"`.

## [0.3.0](https://github.com/ynishi/mlua-swarm/compare/v0.2.1...v0.3.0) - 2026-07-05

### Added

- *(operator)* wire worker binding through the delegate axis

## [0.2.1](https://github.com/ynishi/mlua-swarm/compare/v0.2.0...v0.2.1) - 2026-07-05

### Added

- adopt mlua-flow-ir 0.1.1 with call_extern (externs) support

## [0.2.0](https://github.com/ynishi/mlua-swarm/compare/v0.1.4...v0.2.0) - 2026-07-05

### Added

- *(operator)* bake worker binding from Blueprint into spawn path

### Other

- resolve remaining clippy warnings
- apply cargo fmt to sqlite store modules

## [0.1.4](https://github.com/ynishi/mlua-swarm/compare/v0.1.3...v0.1.4) - 2026-07-05

### Added

- *(release)* adopt release-plz for automated version bump + crates.io publish

### Fixed

- *(release)* stop member-crate CHANGELOG stubs + fix compare-link tag names

## [0.1.3] — 2026-07-05

### Fixed
- `server.json` version was still `0.1.0` in the v0.1.2 tag, causing
  the `publish-mcp-registry` job to fail its
  `SERVER_VERSION != tag` guard. Bumped alongside the Cargo
  workspace. The OCI `identifier` (`ghcr.io/ynishi/mse:<version>`)
  is bumped in lockstep — Docker image tag is still the actual
  version literal per the cargo-dist runbook.

### Note
- The `publish-homebrew-formula` job also failed for the v0.1.2 tag,
  because the `ynishi/homebrew-tap` repository was created empty and
  has no `main` branch for the formula commit to target. This is
  bootstrap state, not code state, and is fixed out-of-band by
  seeding the tap repo before this tag is pushed.

## [0.1.2] — 2026-07-05

### Fixed
- Windows build: `mse serve`'s SIGTERM handler and `mse mcp`'s
  `launchctl` uid lookup were unconditionally referencing
  `tokio::signal::unix` / `nix::unistd::Uid`, which do not exist on
  Windows. Both are now `#[cfg(unix)]`-gated (the SIGTERM waiter
  becomes a never-resolving future on non-Unix so the `ctrl_c` arm of
  the shutdown `select!` still fires; the `launchctl` module's uid is a
  placeholder on non-Unix since `launchctl` itself is absent there).
  `nix` moved to a `[target.'cfg(unix)'.dependencies]` block. Detected
  by cargo-dist's `x86_64-pc-windows-msvc` target on the v0.1.1 tag.

### Added
- `.github/workflows/ci.yml` — `cargo check` on
  Ubuntu / macOS / Windows and `cargo test` on Ubuntu / macOS for every
  push/PR. Catches unix-only-API regressions before they reach a
  cargo-dist release tag.

## [0.1.1] — 2026-07-05

### Added
- SQLite-backed persistence for all four in-crate stores via `rusqlite-isle`
  (thread-isolated `Connection`, single-writer FIFO discipline):
  `SqliteIssueStore`, `SqliteEnhanceSettingStore`, `SqliteEnhanceLogStore`,
  `SqliteOutputStore`. In-memory backends remain the default.
- `mse serve` gained four `--<store>-store-path` flags (and matching
  `<store>_store_path` TOML fields) selecting the SQLite backend per store:
  `--issue-store-path`, `--enhance-setting-store-path`,
  `--enhance-log-store-path`, `--output-store-path`. Omit any of them to
  fall back to the in-memory default.
- `mlua_swarm_server::build_router_with_ws_factory_and_output` — new
  5-argument variant that lets callers inject a custom `Arc<dyn OutputStore>`
  (the 4-argument form now delegates with `None` for compatibility).
- Graceful SQLite shutdown: `mse serve` collects each backend's
  `AsyncIsleDriver` and drains them via `driver.shutdown().await` after the
  Ctrl-C / SIGTERM handler, so SQLite threads join cleanly.
- `EnhanceSettingStoreError::Other` and `EnhanceLogStoreError::Other`
  variants to carry backend-specific failures (SQLite / IO / serde).

## [0.1.0] — 2026-07-04

### Added
- Initial release of mlua-swarm engine.
- `mlua-swarm-schema`: Blueprint schema (Blueprint / AgentDef / AgentKind / Hints / Strategy / Metadata).
- `mlua-swarm` (root): Swarm engine host — long-running stateful runtime with Role/Verb gate, CapToken, 3-stage pipeline, Middleware overlay, git2 / inmemory Blueprint store, enhance pipeline.
- `mlua-swarm-server`: HTTP + WebSocket server (task API, Blueprint store, Operator WS sessions).
- `mlua-swarm-cli`: `mse` binary with `serve` and `mcp` subcommands (MCP adapter for AI agents).

[Unreleased]: https://github.com/ynishi/mlua-swarm/compare/v0.1.3...HEAD
[0.1.3]: https://github.com/ynishi/mlua-swarm/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/ynishi/mlua-swarm/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/ynishi/mlua-swarm/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/ynishi/mlua-swarm/releases/tag/v0.1.0
