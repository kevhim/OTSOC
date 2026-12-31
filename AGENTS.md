# AI Coding Agent Instructions

When working on this repository, you MUST:

- Read the V6 architecture (`docs/architecture/architecture.md`).
- Read `ARCHITECTURE_RULES.md` and `DEFINITION_OF_DONE.md`.
- Read relevant ADRs in `docs/architecture/decisions/`.
- Inspect existing code before modifying it.
- Work ONLY on the requested phase/task.
- Avoid silent architecture changes.
- Preserve offline operation.
- Preserve passive OT safety.
- Consider low-spec constraints.
- Run tests and report failures.
- NEVER implement unsafe OT actions unless explicitly requested for an isolated lab.

## Context System

Before substantial work:
- read `docs/context/CONTEXT_INDEX.md`
- read `docs/context/PROJECT_CONTEXT.md`
- read relevant task-specific context
- inspect ADRs
- inspect source/tests

After substantial work:
- update `docs/context/CURRENT_STATE.md`
- update relevant context
- update roadmap context

## Git Workflow

- **Never perform implementation directly on `main`.** Work on feature/fix/security branches.
- **Always inspect git status before making changes.**
- **Never discard user changes.** Preserve existing developer work. Ask for approval before any operation that could discard or rewrite work.
- **Never force-push.**
- **Never rewrite published history.**
- **Never use `git reset --hard` unless explicitly approved.**
- **Never use `git clean -fd` unless explicitly approved.**
- **Never commit secrets.**
- **Keep commits logically scoped.** Use Conventional Commits.
- **Run relevant tests before committing.**
- **Report branch, commits, tests and working-tree state at task completion.**
- **Do not use destructive Git commands to solve implementation problems.**

## Loop Prevention

- One task, one branch, one PR, with "Done when" written first.
- Test locally before pushing. Never push while CI is running.
- At most 2 fix pushes for a CI failure, then stop and report.
- Never weaken or skip a test.
- No new gates, sub-phases or evidence documents unless I ask.
- Extra ideas go in a "later" list.
