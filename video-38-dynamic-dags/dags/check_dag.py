"""Our small helper, not a dag. Usage: python check_dag.py ipl_match.py   It loads one Airflow dag file."""
import runpy, sys

runpy.run_path(sys.argv[1])
print("loaded:", sys.argv[1])
