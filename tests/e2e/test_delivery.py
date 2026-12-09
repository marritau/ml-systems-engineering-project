from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def test_compose_declares_ui_and_monitoring():
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for snippet in ("\n  ui:\n", "\n  prometheus:\n", "\n  grafana:\n", "sms-operations"):
        assert snippet in text


def test_monitoring_and_one_pager_exist():
    assert (ROOT / "monitoring/prometheus/prometheus.yml").is_file()
    assert (ROOT / "monitoring/grafana/dashboards/operations.json").is_file()
    assert (ROOT / "monitoring/grafana/dashboards/quality.json").is_file()
    assert (ROOT / "monitoring/grafana/provisioning/alerting/rules.yaml").is_file()
    html = (ROOT / "docs/one-pager.html").read_text(encoding="utf-8")
    assert "SMS Spam Review" in html
    assert "UCI" in html
    assert "не удаля" in html
    pdf = (ROOT / "docs/one-pager.pdf").read_bytes()
    assert pdf.startswith(b"%PDF")


def test_readme_points_at_the_user_path():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    for snippet in ("localhost:8501", "localhost:3002", "one-pager.pdf", "docker compose up"):
        assert snippet in readme
