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
- Do not mark a stage complete without user acceptance and recorded verification results.

## Git commit authorization

- AI must not run `git commit` without the user's explicit authorization in the current conversation.
- Before requesting authorization, AI must report the files to be committed, the proposed commit message, and the verification results, then wait for the user's decision.
- Each authorization applies only to the specific commit the user approves; it does not authorize later commits.
- When the user chooses to commit personally, AI must prepare and inspect the workspace but must not run `git commit` on the user's behalf.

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

## Process records and experiment reports

- Follow the rule: “开发中记录事实，开发完成后写报告” (record verifiable facts during development; write the formal report after development is complete).
- Record development facts while each task is verified in the current stage's single development log under `docs/dev-log/`: exact commands, exit status, input/output counts, failures and fixes, verification conclusions, and environment or Git details when relevant. Do not reconstruct results from memory at the end.
- Do not create `reports/<stage>/evidence/`, numbered evidence/log files, or screenshot directories. The only required report document under `reports/<stage>/` is `experiment-report-outline.md`. Program-generated data summaries or figures may remain at their configured output paths, but they are runtime artifacts, not process evidence logs.
- The legacy `reports/s2/evidence/` and `reports/s3/evidence/` directories were removed on 2026-12-15 and must not be recreated. The frozen S2 development log and historical plans remain unchanged.
- Never fabricate results or command output. Clearly distinguish actual observed results from plan expectations and unexecuted placeholders.
- Do not include passwords, tokens, `.env` contents, raw datasets, JDBC JARs, or other secrets/large generated artifacts in docs, reports, or Git. YARN application IDs, timestamps, and runtimes may differ across runs; reproducible counts and test results must be recorded separately.
- Use `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` as the report-writing checklist. Prepare and maintain the stage report outline during development; write the polished experiment report only after the stage is accepted. Do not collect or retain screenshots as project evidence.

## Scope rule

Do not add FastAPI, MLflow, Airflow, Docker, model monitoring, or other resume enhancements until the course assignment is complete.
