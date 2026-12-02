"""Save the PLAN_PROGRESS samples of a planner Job as CSV, for plot_fleet.py.

    uv run --with huggingface_hub docs/images/progress_csv.py NAMESPACE/JOB_ID "ABOUT" > docs/images/data/NAME.csv

ABOUT is the first comment line of the file: the source, the files, the size, the date.
The logs come from the Jobs API, with the time of each line: the PLAN_PROGRESS lines
themselves have no time. The planner writes one PLAN_PROGRESS line every 5 s.
"""

import csv
import json
import sys
from datetime import datetime

from huggingface_hub import constants, get_session
from huggingface_hub.utils import build_hf_headers

COLUMNS = ["t_s", "target", "active", "running", "hf_mibps_5s"]
HEADER = """\
# From the planner's PLAN_PROGRESS lines (client side), one sample every 5 s.
# t_s: seconds since the planner started; target: copiers the fleet size allows;
# active: copiers launched (running or waiting for a machine); running: copiers running;
# hf_mibps_5s: bytes fed to the upload by the whole fleet, MiB/s over the last 5 s.
"""


def events(job):
    """The log lines of a Job, as (time, text), from its server-sent events."""
    namespace, job_id = job.split("/")
    url = f"{constants.ENDPOINT}/api/jobs/{namespace}/{job_id}/logs"
    with get_session().stream("GET", url, headers=build_hf_headers(), timeout=60) as response:
        response.raise_for_status()
        for line in response.iter_lines():
            if line.startswith("data: "):
                event = json.loads(line[len("data: ") :])
                yield datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00")), event["data"]


def main(job, about):
    out = csv.writer(sys.stdout, lineterminator="\n")
    sys.stdout.write(f"# {about}\n{HEADER}")
    out.writerow(COLUMNS)
    start = None
    for time, text in events(job):
        start = start or time  # the first line: "===== Job started at ... ====="
        if text.startswith("PLAN_PROGRESS "):
            p = json.loads(text[len("PLAN_PROGRESS ") :])
            t_s = round((time - start).total_seconds())
            out.writerow([t_s, p["target"], p["active"], p["running"], p["hf_mibps_5s"]])


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
