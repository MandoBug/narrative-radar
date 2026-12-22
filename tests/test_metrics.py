import time
from datetime import datetime, timezone

from prometheus_client import REGISTRY

from worker import report_delay


def seen(seconds_ago):
    moment = datetime.fromtimestamp(time.time() - seconds_ago, timezone.utc)
    return {"time": moment.isoformat()}


def test_reports_how_late_the_posts_were():
    report_delay([seen(120), seen(3), seen(40)])
    newest = REGISTRY.get_sample_value("radar_newest_post_seconds")
    assert round(time.time() - newest) == 3
    assert REGISTRY.get_sample_value("radar_delay_seconds_bucket", {"le": "5.0"}) == 1
    assert REGISTRY.get_sample_value("radar_delay_seconds_count") == 3
