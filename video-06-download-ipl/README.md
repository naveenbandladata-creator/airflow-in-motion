# Episode 6: Download Real IPL Data with Airflow (and the Top-Level Code Trap)

Video: https://youtu.be/6IW9hCT78UI  
Branch: `ep06-download-ipl`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## Files
- `dags/ipl_report.py`: download the Cricsheet IPL zip, find the newest match, print the top 3 batters
- `mistakes/ipl_report_toplevel.py`: the download outside a `@task` (top-level code)

## What happened in our runs (20 Dec 2026)
- `ipl_json.zip`: 5,214,168 bytes, 1,243 matches; newest: 31 May 2026, Gujarat Titans vs Royal Challengers Bengaluru
- `REPORT: V Kohli 75`, `Washington Sundar 50`, `VR Iyer 32`
- Top-level download, dag PAUSED: `DOWNLOADING` printed at 00:25:44, 00:26:18, 00:26:49, 00:27:21. Nothing after moving it into a task.
- The site sends a "checking your browser" page to plain Python; a browser-style User-Agent header gets the zip.

Data: [Cricsheet](https://cricsheet.org), Open Data Commons Attribution License.
