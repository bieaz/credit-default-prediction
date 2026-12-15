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

## Evidence and experiment reports

- Follow the rule: “开发中留证据，开发完成后写报告” (capture evidence during development; write the report after development is complete).
- Capture evidence while each task is being verified; do not try to reconstruct commands, counts, failures, screenshots, or environment details from memory at the end.
- Keep raw evidence under `reports/<stage>/evidence/`, including command output, exit status, input/output counts, environment versions, Git commit, failures and fixes, and screenshot references. Use text logs as the primary evidence and screenshots as supporting evidence.
- Capture rough evidence throughout development, but take the final report screenshots only after the stage implementation and complete flow have stabilized. Re-run the reproducible flow once against the final code and record the Git commit being demonstrated.
- Never fabricate a screenshot or result. Clearly distinguish actual captured results, expected values from a plan, and unexecuted placeholders.
- Do not include passwords, tokens, `.env` contents, raw datasets, JDBC JARs, or other secrets/large generated artifacts in evidence or Git. YARN application IDs, timestamps, and runtimes may differ across runs; reproducible counts and test results must be recorded separately.
- Use `docs/reporting/EXPERIMENT_REPORT_GUIDE.md` as the report-writing checklist. The polished experiment report is written after the stage is accepted, while the evidence index and report outline are prepared during the stage.

## Scope rule

Do not add FastAPI, MLflow, Airflow, Docker, model monitoring, or other resume enhancements until the course assignment is complete.
