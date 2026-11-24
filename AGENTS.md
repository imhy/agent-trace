# Repository Guidelines

## Project structure

This repository currently tracks three Markdown documents in `doc/`. Choose the document that owns the change.

- [Framework](doc/Agent_Trajectory_Framework_v0.12.md) defines the tracing architecture, requirements, and acceptance criteria. Part II §9 describes the planned Rust crates and their responsibilities.
- [MVP implementation plan](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.1.md) sets the build order, demo scenario, and exit checks. Consult it for decisions specific to the prototype.
- [Competitor comparison](doc/Agent_Trajectory_Competitor_Comparison_v0.12.md) records external evidence and benchmark assumptions. Cite the primary source beside any revised capability claim.

## Development commands

Run these from the Git root. The Rust workspace, test harness, and local PostgreSQL and MinIO stack are planned for Stage A. Build, test, and startup commands will apply once that work lands.

- `git ls-files doc/` lists the tracked document editions.
- `rg -n 'E2|B42' doc/` locates the stable-receipt check and its example across documents.
- `git diff --check` flags whitespace errors in unstaged changes. Use `git diff --cached --check` after staging.

## Markdown style and naming

Follow the heading hierarchy of the document you edit. Use backticks for crate names, operations, and example identifiers. For a new edition, follow `Agent_Trajectory_<Topic>_v<version>.md`, match the version in the title, and update relative links in companion documents.

## Validation

Preview changed tables and follow edited links and section anchors. If a design change affects an MVP exit check, verify the demo still exercises it. For example, retrying batch `B42` with identical content must return the original receipt under E2.

## Commits and pull requests

Git history contains only `init`. Use a short, imperative subject such as `Clarify receipt retries in E2`. In the pull request, identify the affected requirement or plan step, explain the decision, and list the checks you performed. Link a related issue when one exists.
