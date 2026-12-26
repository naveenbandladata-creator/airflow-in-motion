"""Ep 34, only for the test: writes a wrong score into our copy of the match file. 82 becomes 28."""
import json, shutil, sys, zipfile
SRC, DAY, WHO, WANT = "/tmp/ipl_json.zip", "2026-05-16", "A Raghuvanshi", 28
out = zipfile.ZipFile("/tmp/typo.zip", "w", zipfile.ZIP_DEFLATED); z = zipfile.ZipFile(SRC)
for n in z.namelist():
    data = z.read(n)
    if n.endswith(".json"):
        m = json.loads(data)
        if m["info"]["dates"][0] == DAY:
            balls = [b for i in m["innings"] for o in i["overs"] for b in o["deliveries"] if b["batter"] == WHO]
            total = sum(b["runs"]["batter"] for b in balls)
            for b in balls:
                cut = min(b["runs"]["batter"], total - WANT); b["runs"]["batter"] -= cut; total -= cut
            if balls: print(WHO, "is now", total)
            data = json.dumps(m)
    out.writestr(n, data)
out.close(); shutil.move("/tmp/typo.zip", SRC)
