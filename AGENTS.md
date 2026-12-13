# Project Working Agreement

This repository is developed in stages. A session must advance only one stage.

## Required reading at session start

1. `docs/PROJECT_STATE.md`
2. The current stage log linked from `docs/dev-log/INDEX.md`
3. The current stage plan in `docs/superpowers/plans/`
4. Any real open questions recorded in the current stage log

## Required process

- Read the stage scope and explicitly avoid work from later stages.
- Maintain exactly one development log per stage.
- During a stage, update that same log instead of creating per-session logs.
- Ask only one question at a time, and only when a real implementation choice, anomaly, failure, or validation issue appears.
- Do not pre-generate a question bank. Questions must arise from the actual development process.
- Record interface changes before and after implementation.
- Verify with actual commands and outputs.
- Update `docs/dev-log/INDEX.md` and `docs/PROJECT_STATE.md` at the end of each work session.
- Do not mark a stage complete without user acceptance and evidence.

## Development log lifecycle

- One stage has one file named `YYYY-MM-DD-SX-stage-name.md`.
- The file may be edited during the stage as understanding, interfaces, and implementation change.
- Add dated entries inside the same file when work continues in later sessions.
- Do not create `session-2`, `session-3`, or other duplicate logs for the same stage.
- After the stage is accepted, freeze the stage log except for explicitly marked corrections.

## Interface changes

Record interface name, before, after, affected modules, compatibility handling, and verification method in the current stage log.

## AI declaration

Every stage development log must record what AI assisted with and how the human verified the output. This supports the course AI usage declaration.

## Scope rule

Do not add FastAPI, MLflow, Airflow, Docker, model monitoring, or other resume enhancements until the course assignment is complete.
