---
title: Policy Recheck Before an AI Agent Acts
emoji: 🛡️
colorFrom: blue
colorTo: green
sdk: static
app_file: index.html
pinned: false
license: mit
---

# Policy Recheck Before an AI Agent Acts

A browser-only simulation of a human-approved, queued action. Run an unchanged policy and then a policy withdrawal to see both the decision trace and the resulting synthetic writes.

No real records, model calls, external writes, or credentials are involved. The browser uses in-memory state. The [companion Python integration test](https://github.com/ashutoshrana/integration-automation-patterns/blob/main/examples/governed_service_demo.py) uses SQLite and a resumed worker process. This illustrative Space does not establish production behavior, network-failure resilience, or standards conformance.

[Open the public Hugging Face Space](https://huggingface.co/spaces/ashuenterprise/policy-recheck-demo) · [Open the demo directly](https://ashuenterprise-policy-recheck-demo.static.hf.space/).

## Local check

Open `index.html` in a browser, or run `node --test examples/policy-recheck-space/test.cjs` from the repository root. The test runs the page’s submit handler for both scenarios and checks that a repeat run starts fresh. This is not a full browser automation test.
