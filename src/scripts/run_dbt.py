"""Run dbt through its Python API instead of the dbt executable.

Some Windows machines (Smart App Control / Application Control policies) block the
unsigned dbt.exe created in .venv; calling dbt from Python avoids that.
Usage: python src/scripts/run_dbt.py build --project-dir src/dbt_tgv --profiles-dir src/dbt_tgv --target local
"""
import sys

from dbt.cli.main import dbtRunner

result = dbtRunner().invoke(sys.argv[1:])
sys.exit(0 if result.success else 1)
