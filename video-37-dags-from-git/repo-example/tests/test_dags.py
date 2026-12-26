"""Every dag file must load. This runs on every push."""
import sys
from pathlib import Path
from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).parent.parent / "dags"
sys.path.insert(0, str(DAGS))        # so that our dags find ipl_common.py


def test_no_import_errors():
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    assert "ipl_match" in bag.dags
