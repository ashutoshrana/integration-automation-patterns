# Contributing

Contributions should improve the repository as a practical architecture resource for enterprise integration and workflow automation.

## Good contributions

- reusable integration patterns
- public-safe event and workflow examples
- operational tradeoff documentation
- diagrams, ADRs, and observability guidance

## Avoid

- customer-specific examples
- vendor marketing language
- one-off scripts without architectural explanation

## Release checklist

Compare `ECOSYSTEM.md`, `ROADMAP.md`, and the changelog status headings with `pyproject.toml` and the modules under `src/integration_automation_patterns/` before tagging a release. A broker, webhook, or resilience row should say implemented only when that module is in the tree. Leave the published version unchanged until the release itself.
