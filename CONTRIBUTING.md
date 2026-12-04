# Contributing to DQX

Thanks for your interest in contributing to DQX! This page describes how to propose a change and get it merged.
For local setup, testing and coding guidelines, see the [development guide](https://databrickslabs.github.io/dqx/docs/dev/contributing/).

## Contribution process

Every change starts with an issue. Agreeing on the problem and the approach before writing code avoids duplicated effort,
makes sure the change fits the project's goals and roadmap, and makes reviews faster.

1. **Search existing issues first.** Check [open and closed issues](https://github.com/databrickslabs/dqx/issues?q=is%3Aissue)
   for the bug or feature you have in mind.
   - If an issue exists and is **assigned to someone**, it's already being worked on. Comment on the issue if you'd like to
     help or have ideas, rather than opening a competing pull request.
   - If an issue exists and is **unassigned**, comment on it to say you'd like to take it on.
   - If no issue exists, open one using the [issue templates](https://github.com/databrickslabs/dqx/issues/new/choose)
     (Bug Report or Feature Request). Tick **I would like to work on this issue** if you plan to implement it yourself.
   - For questions or broader ideas, start a [discussion](https://github.com/databrickslabs/dqx/discussions) instead.
2. **Get the issue assigned to you.** A maintainer will assign the issue once the scope is clear (if you have write access
   to the repository, assign it to yourself). If you have questions or need clarification, ask in the issue comments before
   you start. For non-trivial changes (new public APIs, new dependencies, behavior changes), also agree on the approach there.
3. **Open a pull request** that follows the [pull request guidelines](#pull-requests) below.
4. **Address review feedback.** Reviewers are assigned automatically. Once approved, a maintainer merges the pull request
   and the change ships in the next release.

## Pull requests

- **Link exactly one issue**, with a closing keyword in the description (e.g. `Resolves #123`) or from the pull request's
  *Development* sidebar. Reference any related issues without a closing keyword. If you split work across several pull
  requests, give each its own issue.
- **Be assigned to that issue** (see [Contribution process](#contribution-process)).
- **Fill in every section of the [pull request template](.github/pull_request_template.md)**: changes, linked issue, tests,
  and documentation/demos.
- **Start the title with the component** it changes, followed by an imperative summary. Titles appear in the release notes,
  and the component's label is added to the pull request automatically. Issues use the same labels (maintainers add them
  when triaging).

  | Title prefix | Label            | Use for                                                                            |
  |--------------|------------------|------------------------------------------------------------------------------------|
  | `[CORE]:`    | `DQX Core`       | Python library under `src/`, CLI, workflows, Core docs                             |
  | `[STUDIO]:`  | `DQX Studio`     | DQX Studio under `app/`, user docs under `docs/dqx/docs/studio/`                   |
  | `[MCP]:`     | `MCP`            | MCP server under `mcp-server/`                                                     |
  | `[DOCS]:`    | `documentation`  | Documentation-only changes                                                         |
  | `[CI]:`      | `github_actions` | GitHub workflows, build and release tooling                                        |

  For example: `[CORE]: Add is_valid_email check function`.
- **Sign your commits** with GPG (`git commit -S`). Pull requests with unsigned commits can't be merged.
  See the [Git setup notes](https://databrickslabs.github.io/dqx/docs/dev/contributing/#first-contribution).
- **Open a draft pull request** if the work isn't ready for review yet. Integration and end-to-end tests only run once
  the pull request is marked as ready for review. For pull requests from forks, a maintainer runs them for you.

Release pull requests don't need an issue.

### Automated pull request check

A GitHub Action checks each pull request into `main` (bots excluded) against these rules and leaves one comment listing
anything to fix; issue problems also add the `needs-issue` label. It re-checks when you edit the pull request or the
linked issue is assigned, closed or reopened, and removes the comment and `needs-issue` once everything is fixed. It also
adds the component label from the title prefix (and never removes it). It never closes a pull request. On release pull
requests, ignore it.

## Definition of Done

Please make sure the following items are done before marking your pull request as ready for review:

- [ ] **Code formatting**: Code is formatted consistently with the project style (`make fmt`).
- [ ] **Linting & checks**: Code passes linting and static analysis (`make lint`).
- [ ] **Testing**: Unit, integration, and e2e tests cover changes and all tests pass (`make test`, `make integration`, `make e2e`).
  Performance tests (`make perf`) run nightly and do not need to pass before submitting a pull request.
  Follow the [test pyramid](https://martinfowler.com/articles/practical-test-pyramid.html) principles: most changes should be
  covered with unit tests, supplemented by integration tests when necessary, and only rarely with end-to-end or performance tests.
- [ ] **Docstrings**: Public functions, classes, and modules include [Google Style Python Docstrings](https://sphinxcontrib-napoleon.readthedocs.io/en/latest/example_google.html)
  that are clean and consistent ([guidance](https://databrickslabs.github.io/dqx/docs/dev/contributing/#writing-docstrings)).
- [ ] **Documentation**: If user-facing behavior changes, docs are updated ([docs authoring](https://databrickslabs.github.io/dqx/docs/dev/docs_authoring/)).
- [ ] **Agent skills**: If a public API changes, the matching skill under [`skills/`](skills/) is updated
  ([guidance](https://databrickslabs.github.io/dqx/docs/dev/contributing/#updating-ai-assistant-skills)).
- [ ] **Demos**: If applicable, demos are updated or created to showcase new features or changes.
- [ ] **Commit signing**: Commits are GPG-signed.
- [ ] **Pull request requirements**: The pull request follows the [pull request guidelines](#pull-requests) and its description explains the changes clearly.
- [ ] **Backward compatibility**: Changes don't break existing APIs, or breaking changes are clearly documented in the pull request.
- [ ] **Security considerations**: Sensitive data (keys, passwords, etc.) is not hardcoded or exposed.
- [ ] **Performance considerations**: New code does not introduce obvious performance bottlenecks. Benchmarks are added if performance is a concern.

## Maintainers

Maintainers review and merge pull requests, triage issues, and guide the project's direction. For a question or change
in a specific area, mention the maintainers responsible for it in the issue or pull request.

| Maintainer       | GitHub                                           | Areas                                               |
|------------------|--------------------------------------------------|-----------------------------------------------------|
| Marcin Wojtyczka | [mwojtyczka](https://github.com/mwojtyczka)       | Project-wide                                        |
| Alex Ott         | [alexott](https://github.com/alexott)             | Project-wide                                        |
| Greg Hansen      | [ghanse](https://github.com/ghanse)               | Project-wide                                        |
| Varun Bhandary   | [vb-dbrks](https://github.com/vb-dbrks)           | AI-assisted features, ODCS data contracts           |
| Tasha Yang       | [berrybluecode](https://github.com/berrybluecode) | DQX Studio                                          |
| Oliver Gordon    | [OGordon100](https://github.com/OGordon100)       | DQX Studio                                          |

## Development guide

The [development guide](https://databrickslabs.github.io/dqx/docs/dev/contributing/) on the docs site covers:

- [First principles](https://databrickslabs.github.io/dqx/docs/dev/contributing/#first-principles) (e.g. favoring standard libraries over new dependencies)
- [Step-by-step first contribution](https://databrickslabs.github.io/dqx/docs/dev/contributing/#first-contribution), including Git and GPG setup,
  and how CI runs on draft pull requests and pull requests from forks
- [Local setup](https://databrickslabs.github.io/dqx/docs/dev/contributing/#local-setup), including DQX Studio development
- [Running integration tests](https://databrickslabs.github.io/dqx/docs/dev/contributing/#running-integration-tests-and-code-coverage)
- [Troubleshooting](https://databrickslabs.github.io/dqx/docs/dev/contributing/#troubleshooting)

AI coding agents should also follow [AGENTS.md](AGENTS.md).
