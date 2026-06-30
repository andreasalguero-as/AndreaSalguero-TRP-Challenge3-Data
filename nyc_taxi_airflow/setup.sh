#!/usr/bin/env bash
# =============================================================================
# setup.sh — Install & configure Airflow locally (no Docker needed)
# Run once: bash setup.sh
# =============================================================================
set -e  # stop on any error

# ── Where this script lives ───────────────────────────────────────────────────
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo ""
echo "========================================"
echo "  NYC Taxi Airflow — Local Setup"
echo "========================================"
echo "Project folder: $PROJECT_DIR"
echo ""

# ── 1. Create a Python virtual environment ────────────────────────────────────
echo "▶ Step 1/5 — Creating virtual environment (.venv) ..."
python3 -m venv "$PROJECT_DIR/.venv"
source "$PROJECT_DIR/.venv/bin/activate"
pip install --upgrade pip --quiet

# ── 2. Install Airflow + dependencies ─────────────────────────────────────────
echo "▶ Step 2/5 — Installing Apache Airflow 2.9.1 (this takes ~3 min) ..."
PYTHON_VERSION="3.$(python3 -c 'import sys; print(sys.version_info.minor)')"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-2.9.1/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow==2.9.1" \
    --constraint "$CONSTRAINT_URL" \
    --quiet

# ── 3. Install data dependencies ───────────────────────────────────────────────
echo "▶ Step 3/5 — Installing pandas, pyarrow ..."
pip install pandas pyarrow --quiet

# ── 4. Configure Airflow to use local folders ─────────────────────────────────
echo "▶ Step 4/5 — Configuring Airflow ..."
export AIRFLOW_HOME="$PROJECT_DIR/airflow_home"
mkdir -p "$AIRFLOW_HOME"

# Write a minimal airflow.cfg override via environment (SequentialExecutor
# uses SQLite for the metadata DB — no Postgres needed)
cat > "$PROJECT_DIR/airflow_home/airflow.cfg" << EOF
[core]
dags_folder = $PROJECT_DIR/dags
executor = SequentialExecutor
load_examples = False

[database]
sql_alchemy_conn = sqlite:///$PROJECT_DIR/airflow_home/airflow.db

[logging]
base_log_folder = $PROJECT_DIR/logs

[webserver]
web_server_port = 8080
EOF

# Initialise the Airflow metadata database
airflow db migrate

# Create admin user (username: admin  password: admin)
airflow users create \
    --username admin \
    --password admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@localhost \
    2>/dev/null || true   # ignore "user already exists" on re-runs

# ── 5. Write the activation helper ────────────────────────────────────────────
echo "▶ Step 5/5 — Writing activate_airflow.sh helper ..."
cat > "$PROJECT_DIR/activate_airflow.sh" << ACTIVATE
#!/usr/bin/env bash
# Source this file to activate the environment in any new terminal:
#   source activate_airflow.sh
export AIRFLOW_HOME="$PROJECT_DIR/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_DIR/dags"
# Make the modules importable by Airflow workers
export PYTHONPATH="$PROJECT_DIR/modules:\$PYTHONPATH"
source "$PROJECT_DIR/.venv/bin/activate"
echo "✅  Airflow environment active. AIRFLOW_HOME=$PROJECT_DIR/airflow_home"
ACTIVATE
chmod +x "$PROJECT_DIR/activate_airflow.sh"

echo ""
echo "========================================"
echo "  ✅  Setup complete!"
echo "========================================"
echo ""
echo "Next steps:"
echo "  1. Open TWO terminal tabs in this folder."
echo ""
echo "  Tab 1 — start the web UI:"
echo "    source activate_airflow.sh"
echo "    airflow webserver"
echo ""
echo "  Tab 2 — start the scheduler:"
echo "    source activate_airflow.sh"
echo "    airflow scheduler"
echo ""
echo "  Then open: http://localhost:8080  (admin / admin)"
echo ""
