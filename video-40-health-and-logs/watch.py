"""Ep 40. Watches Airflow from outside. Run it on another computer than Airflow, if you can: python watch.py"""
import smtplib, time
import requests

URL = "http://localhost:8080/api/v2/monitor/health"
PARTS = ("metadatabase", "scheduler", "triggerer", "dag_processor")


def problems():
    try:
        health = requests.get(URL, timeout=10).json()
    except requests.RequestException:
        return ["no answer at all"]
    return [part for part in PARTS if health[part]["status"] != "healthy"]


def mail(text):
    print(time.strftime("%H:%M:%S"), "mail:", text, flush=True)
    with smtplib.SMTP("localhost", 1025) as smtp:
        smtp.sendmail("watch@example.com", "priya@example.com",
                      f"From: watch@example.com\nTo: priya@example.com\nSubject: Airflow problem: {text}\n\nPlease look now.")


if __name__ == "__main__":
    while True:
        bad = problems()
        print(time.strftime("%H:%M:%S"), bad or "all healthy", flush=True)
        if bad:
            mail(", ".join(bad))
        time.sleep(60)
