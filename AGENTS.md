# Project Working Agreement

This repository is developed in stages. A session must advance only one stage.

## Required reading at session start

1. `docs/PROJECT_STATE.md`
2. The latest entry in `docs/dev-log/INDEX.md`
3. The current stage plan in `docs/superpowers/plans/`
4. The matching question file in `docs/learning/questions/`

## Required process

- Read the stage scope and explicitly avoid work from later stages.
- Ask 1–3 guiding questions before implementing when the user is learning.
- Record interface changes before and after implementation.
- Verify with actual commands and outputs.
- Create a new development log for each session; never overwrite historical logs.
- Update `docs/dev-log/INDEX.md` and `docs/PROJECT_STATE.md` at the end.
- Do not mark a stage complete without user acceptance and evidence.

## Interface changes

Record interface name, before, after, affected modules, compatibility handling, and verification method in the session log.

## AI declaration

Every development log must record what AI assisted with and how the human verified the output. This supports the course AI usage declaration.

## Scope rule

Do not add FastAPI, MLflow, Airflow, Docker, model monitoring, or other resume enhancements until the course assignment is complete.
