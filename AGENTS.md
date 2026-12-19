# Project Working Agreement

This repository is developed in stages. A session must advance only one stage.

## Instruction priority

- User instructions and this file take precedence over generic skill workflows.
- Use the minimum workflow sufficient for the task. A skill must not expand scope, force an unnecessarily long plan, or require redundant verification.
- For small continuations within an approved plan, do not rerun full brainstorming or regenerate the whole plan. Update only affected sections when scope or interfaces change.

## Required reading at session start

1. `docs/PROJECT_STATE.md`
2. The current stage log linked from `docs/dev-log/INDEX.md` (latest entries and open questions)
3. The current stage plan: goal/scope, global constraints, and the current task section. Read other sections only when the task depends on them.

## Required process

- Read the stage scope and explicitly avoid work from later stages.
- Maintain exactly one development log per stage.
- During a stage, update that same log instead of creating per-session logs.
- Ask only one question at a time, and only when a real implementation choice, anomaly, failure, or validation issue appears.
- Do not pre-generate a question bank. Questions must arise from the actual development process.
- Record interface changes as described below.
- Verify with actual commands and outputs:
  - Per task, run the targeted tests covering the affected module or behavior. If shared infrastructure changes, broaden the targeted subset as needed, but do not default to the full suite.
  - Run the full test suite once after the final code or configuration change. Do not rerun pytest for documentation, plan, or development-log-only changes.
  - Run required real integration, YARN, MySQL, Kafka, or training verification once the code and configuration are stable. Repeat only after a relevant change or failure.
  - Do not repeat an unaffected passing verification solely to collect extra evidence.
- Update `docs/dev-log/INDEX.md` and `docs/PROJECT_STATE.md` at the end of a meaningful work session only when stage state, scope, verified results, or next actions changed; avoid no-op rewrites.
- Do not mark a stage complete without user acceptance and recorded verification results.

## Plan format and size

- A stage plan records decisions and acceptance criteria; it is not a copy of the specification or implementation.
- Include: goal, scope/non-goals, key interfaces and decisions, ordered tasks, and acceptance criteria.
- Each task states its outcome, affected files, key behavior or interface, targeted verification, and completion condition.
- Do not copy complete test bodies, full requirement text, or repetitive interface inventories. Include a code block only for an exact value, contract, or algorithm that cannot be stated unambiguously in prose.
- Do not include per-task commit steps by default; commit authorization is handled at the stage or checkpoint level.
- For comparable complexity, aim for a plan roughly 30% shorter than the S3/S4 plans. There is no hard line limit; if a complex stage needs more detail, explain why near the top.
- For an approved plan, patch only the affected sections; do not regenerate the whole plan for small continuation work.

## Git commit authorization

- AI must not run `git commit` without the user's explicit authorization in the current conversation.
- By default, request authorization once at stage completion or at a user-requested checkpoint, rather than after every task. Plans must not require per-task commit steps unless the user requests them.
- Before requesting authorization, AI must report the files to be committed, the proposed commit message, and the verification results, then wait for the user's decision.
- Each authorization applies only to the specific commit the user approves; it does not authorize later commits.
- When the user chooses to commit personally, AI must prepare and inspect the workspace but must not run `git commit` on the user's behalf.

## Development log lifecycle

- One stage has one file named `YYYY-MM-DD-SX-stage-name.md`.
- The file may be edited during the stage as understanding, interfaces, and implementation change.
- Add dated entries inside the same file when work continues in later sessions.
- Do not create `session-2`, `session-3`, or other duplicate logs for the same stage.
- After the stage is accepted, freeze the stage log except for explicitly marked corrections.

## Documentation governance

- `docs/PROJECT_STATE.md` is the single source of truth for the current stage, status, verified baseline, open items, and next actions. Keep it concise; do not duplicate full per-stage verification histories.
- Stage status must be one of `未开始`, `进行中`, `待验收`, `已完成`, `已阻塞`. When a stage status changes, synchronize `docs/PROJECT_STATE.md`, `docs/dev-log/INDEX.md`, `docs/superpowers/plans/INDEX.md`, the stage log header, the plan status, and the stage report outline header.
- `docs/README.md` is the canonical documentation map. `dev-log/` stores stage facts, `superpowers/plans/` stores approved execution plans, `superpowers/specs/` stores the design baseline, and `reports/<stage>/experiment-report-outline.md` stores the working report outline.
- `docs/BACKLOG.md` contains only items that have not entered implementation. Move or remove completed items instead of leaving completed work in the backlog.
- Active documents must not reference deleted documents or legacy `reports/<stage>/evidence/` paths. Frozen logs and historical plans preserve their original facts; add an explicitly dated correction note when a status or path is superseded.

## Interface changes

Record actual public or cross-module interface changes before and after implementation: interface name, before, after, affected modules, compatibility handling, and verification method. Keep this concise; do not inventory internal-only helpers.

## AI declaration

Every stage development log must record what AI assisted with and how the human verified the output. This supports the course AI usage declaration.

## Process records and experiment reports

- Follow the rule: “开发中记录事实，开发完成后写报告” (record verifiable facts during development; write the formal report after development is complete).
- Record one concise factual entry per verified task or meaningful verification milestone in the current stage's single development log under `docs/dev-log/`. Include exact commands, exit status, input/output counts, failures and fixes, verification conclusions, and environment or Git details when relevant. Do not paste full command output or duplicate the same result in multiple places. Do not reconstruct results from memory at the end.
- Do not create `reports/<stage>/evidence/`, numbered evidence/log files, or screenshot directories. The only required report document under `reports/<stage>/` is `experiment-report-outline.md`. Program-generated data summaries or figures may remain at their configured output paths, but they are runtime artifacts, not process evidence logs.
- The legacy `reports/s2/evidence/` and `reports/s3/evidence/` directories were removed on 2026-12-15 and must not be recreated. Frozen logs and historical plans preserve their original facts; append an explicitly dated correction rather than rewriting historical results.
- Never fabricate results or command output. Clearly distinguish actual observed results from plan expectations and unexecuted placeholders.
- Do not include passwords, tokens, `.env` contents, raw datasets, JDBC JARs, or other secrets/large generated artifacts in docs, reports, or Git. YARN application IDs, timestamps, and runtimes may differ across runs; reproducible counts and test results must be recorded separately.
- Use `reports/<stage>/experiment-report-outline.md` as the working report checklist during development; write the polished experiment report only after the stage is accepted. Do not collect or retain screenshots as project evidence.

## Scope rule

Do not add FastAPI, MLflow, Airflow, Docker, model monitoring, or other resume enhancements until the course assignment is complete.
