"""Lock documentation status that had drifted from the source tree."""

import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_python_floor_and_mcp_ranges():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert project["requires-python"] == ">=3.11"
    assert "Programming Language :: Python :: 3.10" not in project["classifiers"]
    extras = project["optional-dependencies"]
    assert extras["mcp"] == ["mcp>=1.30,<2", "PyJWT[crypto]>=2.15.0,<3"]
    assert any(item.startswith("mcp>=2.3,<3") for item in extras["mcp-v2"])
    assert "mcp-v2" not in extras["dev"]
    assert "kafka-python>=2.3.2,<4" in extras["kafka"]
    assert any(item.startswith("confluent-kafka>=2.16.2") for item in extras["confluent-kafka"])
    assert any(item.startswith("aiokafka>=0.15.0") for item in extras["aiokafka"])
    ecosystem = (ROOT / "ECOSYSTEM.md").read_text()
    twilio = next(line for line in ecosystem.splitlines() if line.startswith("| Twilio |"))
    assert "Implemented" in twilio
    ci = (ROOT / ".github/workflows/ci.yml").read_text()
    assert '"3.10"' not in ci
    assert "mcp-v2" in ci


def test_released_changelog_entries_and_broker_status():
    changelog = (ROOT / "CHANGELOG.md").read_text()
    assert "## [0.45.0] — 2026-11-02" in changelog
    assert "## [0.46.0] — 2026-11-02" in changelog
    assert "## [0.45.0] — Unreleased" not in changelog
    assert "## [0.46.0] — Unreleased" not in changelog
    ecosystem = (ROOT / "ECOSYSTEM.md").read_text().splitlines()
    expected = {
        "RabbitMQ": "src/integration_automation_patterns/rabbitmq_envelope.py",
        "AWS SQS / SNS": "src/integration_automation_patterns/sqs_envelope.py",
        "Azure Service Bus": "src/integration_automation_patterns/azure_servicebus_envelope.py",
        "Google Pub/Sub": "src/integration_automation_patterns/gcp_pubsub_envelope.py",
    }
    for label, module in expected.items():
        assert (ROOT / module).is_file()
        row = next(line for line in ecosystem if line.startswith(f"| {label} |"))
        assert "Implemented" in row
        assert "Planned" not in row
