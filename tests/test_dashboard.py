import json

from monitoring_pipeline import config


def test_dashboard_limits_match_the_config():
    path = config.PROJECT_ROOT / "grafana" / "dashboards" / "server-monitoring.json"
    panels = json.loads(path.read_text(encoding="utf-8"))["panels"]
    shown = [panel["fieldConfig"]["defaults"]["thresholds"]["steps"][-1]["value"]
             for panel in panels if panel["title"].startswith("$server")]
    limits = config.load_thresholds()
    assert shown == [limits["cpu_threshold"], limits["mem_threshold"],
                     limits["net_in_threshold"], limits["disk_io_threshold"]]
