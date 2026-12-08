# Airflow in Motion

Code, exercises and proof screenshots for the **Airflow in Motion** video series on the [Data In Motion](https://www.youtube.com/@DataInMotionYT) YouTube channel.

The series takes you from "what is Airflow?" to a working, tested pipeline, then into the topics daily users run into: sensors, branching, dynamic task mapping, executors, warehouses and more. Version used: **Apache Airflow 3.4.0**.

## Who this is for
- You know basic Python and basic SQL, and you can type commands in a terminal.
- You do not need to know Airflow, Docker or Postgres. The first videos explain them.

## How to follow along
Every video has its own folder and its own tag. To get the exact state shown in a video:

```bash
git clone https://github.com/naveenbandladata-creator/airflow-in-motion.git
cd airflow-in-motion
git checkout v01-install     # the tag for video 1
```

Each `video-NN-*` folder has:
- `README.md` - the commands from the video, copy-paste ready
- `exercise.md` - a small task to try yourself (do it before you open the solution)
- `solution.md` - the answer, with the real output we saw
- `troubleshooting.md` - the errors we actually hit, and how we fixed them

`proof/epNN/` holds the evidence used in the video: terminal recordings, timings and screenshots from real runs. Numbers in the videos come from these runs ("in our test"), on a small 2-core cloud machine, so your timings will differ.

## Videos
| # | Video | Tag | Status |
|---|---|---|---|
| 1 | Install Apache Airflow 3 for free (Docker) | `v01-install` | in production |
| 2-31 | See the playlist plan in the channel | | planned |

## Notes
- Airflow runs here through the **official Docker Compose file** from the Airflow docs. The docs say it is for learning and exploration, not for production.
- Public sample data used later in the series (IPL ball-by-ball data) comes from [Cricsheet](https://cricsheet.org). Check their terms and credit them if you reuse the data.
- Windows: the Airflow commands run inside Docker, so most steps are the same. Where a terminal command differs on Windows, the video folder says whether we tested it. We could not test Windows ourselves for Video 1.
