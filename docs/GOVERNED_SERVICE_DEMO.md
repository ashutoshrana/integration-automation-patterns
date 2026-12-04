# Governed service workflow: reproducible local integration

This example composes five libraries with a fake model, synthetic records, and an explicitly synthetic reviewer. It makes no provider calls, sends no telemetry over the network, and creates no real Salesforce or other external records. Business effects are rows in a local SQLite database.

Try the [public policy-recheck demo](https://ashuenterprise-policy-recheck-demo.static.hf.space/) for a focused, in-browser illustration. It compares one simulated write when policy still allows a previously approved action with zero writes when permission is withdrawn. The browser uses in-memory state; the Python integration below separately verifies the subprocess and SQLite behavior.

## One-command bootstrap and run

With the five repositories checked out as siblings at the revisions below, run this single shell command from `integration-automation-patterns`:

```sh
python3 -m venv .venv-demo && .venv-demo/bin/python -m pip install -e '.[test]' -e ../enterprise-rag-patterns -e ../regulated-ai-governance -e ../confidence-escalation -e ../voice-ai-governance opentelemetry-sdk==1.45.1 opentelemetry-api==1.45.1 && .venv-demo/bin/python examples/governed_service_demo.py
```

Dependency installation requires network access; the demo itself uses only local files and processes. Python 3.11+ is required by the integration library. Tested locally on Python 3.14.4; the dedicated CI job uses Python 3.12. To repeat after installation, run only `.venv-demo/bin/python examples/governed_service_demo.py`.

The command creates a fresh temporary directory and prints its path and JSON metrics. An optional `--directory /absolute/new-directory` keeps the artifacts in a chosen location. Use a fresh directory; existing workflow tables are not overwritten. Run `.venv-demo/bin/python -m pytest tests/test_governed_service_demo.py -q` for the regression check.

## Tested source revisions

The [dedicated CI workflow](../.github/workflows/governed-service-demo.yml) installs these exact dependency commits, independently of their published package versions:

| Dependency | Commit |
|---|---|
| enterprise-rag-patterns | `0d926d01627c195d449c45f4635d7b13cc7f0056` |
| regulated-ai-governance | `664a753aa46062d5e07b0e3a35f8fbf2367a4638` |
| confidence-escalation | `b704ac7c695a65ce5c87cff6ea109de3b75be76a` |
| voice-ai-governance | `a24efbc61bb76265588ae375d520a7a543fdc38b` |

The integration package is the current checkout. The demo uses OpenTelemetry API/SDK 1.45.1 and semantic-conventions package 0.66b1. This demo uses general trace/span IDs, parent relationships, names, and durations; it does not claim conformance to evolving GenAI semantic attributes. No prompts, model responses, entity values, or approval text are included in spans. For future GenAI attribute mapping, use the [official development conventions](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/README.md) and pin the adopted schema. The local exporter is deliberately independent of that changing schema.

## What the scenarios prove

1. **Retrieval boundary:** `FERPAContextPolicy` filters private records before the fake model receives them. `model_input.json` records the actual model input, including one authorized fixture and excluding different-person, different-campus, and missing-metadata canaries. `retrieval_audit.log` records access.
2. **Audited action checks:** `GovernedActionGuard` requires an audit sink and emits decision and execution records to SQLite. An explicitly denied action never produces a business effect.
3. **Review and resume:** low confidence persists `pending_review` in SQLite. A fixture reviewer approves three requests. Separate resumed worker processes independently distinguish three cases: current policy and approval still permit the action (one effect); current policy denies a previously approved action (zero); current policy still permits the action but the approval was withdrawn (a distinct trace reason and zero effects). The fixture reviewer is not a real identity/approval system and its updated confidence is a synthetic test input, not a calibrated estimate.
4. **Actual process crash:** the successful worker commits `SQLiteOutbox.consume`, then terminates with exit code 23 before `mark_published`. Its event remains pending. A new process replays it and produces no additional business effect. Deduplication and the effect share the same SQLite transaction; this does not make external network effects atomic.
5. **Handoff privacy:** `WarmTransferStateManager` produces a scrubbed handoff, including its summary. `handoff.json` contains the output; the configured email fixture must be absent.
6. **Shared trace:** W3C trace context follows the subprocess boundary. `spans.jsonl` contains a single shared trace, with local operation spans and elapsed durations. The intentionally killed process can leave its outer span unfinished; a committed child span and SQLite state preserve the observable crash boundary.

The executable asserts zero observed unauthorized disclosures/actions, duplicate effects, and fixture redaction failures. Expected business effects are exactly `success` and `approved`; `revoked` and `denied` finish denied. The `withdrawn_approval` case also finishes without enqueueing anything. Expected escalation classification is 5/5 across these five synthetic fixtures. The JSON reports counts, classifications, persisted state, trace count, and total elapsed milliseconds including process startup. These are bounded local regression results, not production reliability, regulatory compliance, or calibration estimates.

## Review limits

No real LLM, identity provider, human approval UI, enterprise database, or network telemetry backend is exercised. The trusted local fixture database carries authorization state; policy and approval are changed before worker resume in these fixtures. This example does not guarantee atomic validation if either changes between reload and effect, nor does it claim AuthZEN or IEEE conformance. Mandatory audit delivery before execution is enforced, but a process crash can interrupt the subsequent outcome audit; consumers must reconcile durable effects and audit records. SQLite serialization and same-database effects are intentional limits. The normal dependency-light test suite skips this optional integration test when sibling dependencies are absent; the dedicated CI installs them and runs it explicitly.
