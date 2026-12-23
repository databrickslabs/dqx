<!--
Thanks for contributing! Please follow CONTRIBUTING.md: link one issue that is assigned to you, and start the
title with the component, e.g. "[CORE]: Add new check function".
https://github.com/databrickslabs/dqx/blob/main/CONTRIBUTING.md#pull-requests
-->

## Changes
<!-- Summary of your changes that are easy to understand. Add screenshots when necessary -->

### Linked issues
<!-- DOC: Link issue with a keyword: close, closes, closed, fix, fixes, fixed, resolve, resolves, resolved. See https://docs.github.com/en/issues/tracking-your-work-with-issues/linking-a-pull-request-to-an-issue#linking-a-pull-request-to-an-issue-using-a-keyword -->

Resolves #..

### Tests
<!-- How is this tested? Please see the checklist below and also describe any other relevant tests -->

- [ ] manually tested (for Studio changes: by a person in the UI, with a screenshot or short recording below)
- [ ] added unit tests
- [ ] added integration tests
- [ ] (anomaly) new anomaly integration tests are in AnomalyDetection-Extended, or marked `anomaly_core` because they cover a main path Core does not
- [ ] added end-to-end tests
- [ ] added performance tests
- [ ] (Studio) Any Lakebase/Delta schema change is needed (explained above) and adds a new migration step; existing migrations are unchanged

### Documentation and Demos
<!-- Any user facing changes require documentation and demos update -->

- [ ] added/updated demos
- [ ] added/updated docs
- [ ] added/updated agent skills
