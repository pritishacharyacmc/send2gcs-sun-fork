#!/usr/bin/env bash
# Deploy or update send2gcs on a private GCP VM with:
#   1. Auto-generated strong Web UI passphrase stored in Secret Manager (never in VM metadata)
#   2. IAP TCP/SSH firewall rule (35.235.240.0/20 -> ports 22, <PORT>) + IAM binding
#   3. Hardened VM startup script pulling from GitHub, running pytest, and starting systemd
#
# Usage:
#   ./deploy_gcp_vm.sh --project ce-pocs-506004 --zone asia-south1-a
#   ./deploy_gcp_vm.sh --project ce-pocs-506004 --rotate-passphrase --start-tunnel

set -euo pipefail

PROJECT_ID="${CLOUDSDK_CORE_PROJECT:-$(gcloud config get-value project 2>/dev/null || true)}"
ZONE="asia-south1-a"
VM_NAME="send2gcs-test-vm"
MACHINE_TYPE="n2-standard-8"
DISK_SIZE="100GB"
DISK_TYPE="pd-ssd"
NETWORK="ce-demo-vpc"
SUBNET="ce-demo-in-subnet"
SERVICE_ACCOUNT=""
PORT="7879"
AUTH_USER="admin"
SECRET_NAME=""
REPO_URL="https://github.com/pritishacharyacmc/send2gcs-sun-fork.git"
REPO_REF="main"
ROTATE_PASSPHRASE=0
START_TUNNEL=0
IAP_MEMBERS=()

usage() {
  cat <<'EOF'
Usage: deploy_gcp_vm.sh [options]

Options:
  --project <PROJECT_ID>       GCP project ID (default: active gcloud project)
  --zone <ZONE>                GCE zone (default: asia-south1-a)
  --vm-name <NAME>             VM instance name (default: send2gcs-test-vm)
  --machine-type <TYPE>        GCE machine type (default: n2-standard-8)
  --disk-size <SIZE>           Boot disk size (default: 100GB)
  --network <NETWORK>          VPC network name (default: ce-demo-vpc)
  --subnet <SUBNET>            Subnetwork name (default: ce-demo-in-subnet)
  --service-account <EMAIL>    VM service account (default: <PROJECT_NUM>-compute@developer.gserviceaccount.com)
  --port <PORT>                send2gcs Web UI port (default: 7879)
  --auth-user <USER>           Web UI username (default: admin)
  --secret-name <NAME>         Secret Manager secret ID (default: <VM_NAME>-ui-passphrase)
  --iap-member <MEMBER>        IAM member for roles/iap.tunnelResourceAccessor (repeatable)
  --repo-url <URL>             Git repository URL (default: send2gcs-sun-fork)
  --repo-ref <REF>             Git branch/tag (default: main)
  --rotate-passphrase          Generate a new random passphrase version and apply to VM
  --start-tunnel               Open IAP TCP tunnel to port <PORT> after deployment
  -h, --help                   Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --project) PROJECT_ID="$2"; shift 2 ;;
    --zone) ZONE="$2"; shift 2 ;;
    --vm-name) VM_NAME="$2"; shift 2 ;;
    --machine-type) MACHINE_TYPE="$2"; shift 2 ;;
    --disk-size) DISK_SIZE="$2"; shift 2 ;;
    --network) NETWORK="$2"; shift 2 ;;
    --subnet) SUBNET="$2"; shift 2 ;;
    --service-account) SERVICE_ACCOUNT="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --auth-user) AUTH_USER="$2"; shift 2 ;;
    --secret-name) SECRET_NAME="$2"; shift 2 ;;
    --iap-member) IAP_MEMBERS+=("$2"); shift 2 ;;
    --repo-url) REPO_URL="$2"; shift 2 ;;
    --repo-ref) REPO_REF="$2"; shift 2 ;;
    --rotate-passphrase) ROTATE_PASSPHRASE=1; shift ;;
    --start-tunnel) START_TUNNEL=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

log()  { printf "\033[1;34m[deploy]\033[0m %s\n" "$*"; }
ok()   { printf "\033[1;32m[  OK  ]\033[0m %s\n" "$*"; }
warn() { printf "\033[1;33m[ WARN ]\033[0m %s\n" "$*"; }

if [[ -z "${PROJECT_ID}" ]]; then
  echo "Error: --project is required (no active gcloud project configured)." >&2
  exit 1
fi

if [[ -z "${SECRET_NAME}" ]]; then
  SECRET_NAME="${VM_NAME}-ui-passphrase"
fi

if [[ -z "${SERVICE_ACCOUNT}" ]]; then
  PROJECT_NUM="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
  SERVICE_ACCOUNT="${PROJECT_NUM}-compute@developer.gserviceaccount.com"
fi

if [[ "${#IAP_MEMBERS[@]}" -eq 0 ]]; then
  ACTIVE_ACCT="$(gcloud config get-value account 2>/dev/null || true)"
  if [[ -n "${ACTIVE_ACCT}" ]]; then
    IAP_MEMBERS+=("user:${ACTIVE_ACCT}")
  fi
fi

# ------------------------------------------------------------------------------
# 1. Ensure required APIs are enabled
# ------------------------------------------------------------------------------
log "Checking required GCP APIs on ${PROJECT_ID}..."
gcloud services enable compute.googleapis.com iap.googleapis.com secretmanager.googleapis.com \
  --project="${PROJECT_ID}" --quiet
ok "Compute, IAP, and Secret Manager APIs enabled."

# ------------------------------------------------------------------------------
# 2. Generate strong passphrase & store in Secret Manager (never in VM metadata)
# ------------------------------------------------------------------------------
generate_passphrase() {
  if command -v python3 >/dev/null 2>&1; then
    python3 -c '
import secrets, string
alphabet = string.ascii_letters + string.digits + "-_@#+="
chars = [
    secrets.choice(string.ascii_uppercase),
    secrets.choice(string.ascii_lowercase),
    secrets.choice(string.digits),
    secrets.choice("-_@#+="),
] + [secrets.choice(alphabet) for _ in range(24)]
secrets.SystemRandom().shuffle(chars)
print("".join(chars), end="")
'
  else
    openssl rand -base64 24 | tr -d '\n'
  fi
}

SECRET_CREATED=0
if ! gcloud secrets describe "${SECRET_NAME}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  log "Creating Secret Manager secret '${SECRET_NAME}'..."
  gcloud secrets create "${SECRET_NAME}" \
    --replication-policy="automatic" \
    --project="${PROJECT_ID}" \
    --quiet
  SECRET_CREATED=1
fi

HAS_ENABLED_VERSION=0
if gcloud secrets versions list "${SECRET_NAME}" --project="${PROJECT_ID}" \
    --filter="state=ENABLED" --limit=1 --format="value(name)" | grep -q .; then
  HAS_ENABLED_VERSION=1
fi

if [[ "${SECRET_CREATED}" -eq 1 || "${HAS_ENABLED_VERSION}" -eq 0 || "${ROTATE_PASSPHRASE}" -eq 1 ]]; then
  log "Generating new 28-character Web UI passphrase and adding Secret Manager version..."
  NEW_PASS="$(generate_passphrase)"
  printf '%s' "${NEW_PASS}" | gcloud secrets versions add "${SECRET_NAME}" \
    --data-file=- \
    --project="${PROJECT_ID}" \
    --quiet >/dev/null
  unset NEW_PASS
  ok "Passphrase stored securely in Secret Manager (${SECRET_NAME})."
else
  ok "Reusing existing passphrase in Secret Manager (${SECRET_NAME})."
fi

log "Granting secretAccessor on '${SECRET_NAME}' to ${SERVICE_ACCOUNT}..."
gcloud secrets add-iam-policy-binding "${SECRET_NAME}" \
  --project="${PROJECT_ID}" \
  --member="serviceAccount:${SERVICE_ACCOUNT}" \
  --role="roles/secretmanager.secretAccessor" \
  --condition=None \
  --quiet >/dev/null
ok "Secret Manager IAM binding configured."

# ------------------------------------------------------------------------------
# 3. Configure IAP Firewall Rule (35.235.240.0/20 -> TCP 22 & <PORT>) and IAM
# ------------------------------------------------------------------------------
FW_NAME="allow-iap-send2gcs"
IAP_TAG="send2gcs-iap"
log "Configuring IAP firewall rule '${FW_NAME}' on VPC '${NETWORK}' (tcp:22,tcp:${PORT})..."
if gcloud compute firewall-rules describe "${FW_NAME}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud compute firewall-rules update "${FW_NAME}" \
    --project="${PROJECT_ID}" \
    --rules="tcp:22,tcp:${PORT}" \
    --source-ranges="35.235.240.0/20" \
    --target-tags="${IAP_TAG}" \
    --quiet
else
  gcloud compute firewall-rules create "${FW_NAME}" \
    --project="${PROJECT_ID}" \
    --network="${NETWORK}" \
    --direction=INGRESS \
    --action=ALLOW \
    --rules="tcp:22,tcp:${PORT}" \
    --source-ranges="35.235.240.0/20" \
    --target-tags="${IAP_TAG}" \
    --priority=1000 \
    --description="Allow Google IAP TCP/SSH forwarding (ports 22, ${PORT}) to send2gcs" \
    --quiet
fi
ok "IAP firewall rule '${FW_NAME}' active."

for MEMBER in "${IAP_MEMBERS[@]}"; do
  log "Granting roles/iap.tunnelResourceAccessor to ${MEMBER}..."
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="${MEMBER}" \
    --role="roles/iap.tunnelResourceAccessor" \
    --condition=None \
    --quiet >/dev/null
done
ok "IAP tunnel IAM permissions configured."

# ------------------------------------------------------------------------------
# 4. Generate VM startup script (fetches passphrase from Secret Manager at boot)
# ------------------------------------------------------------------------------
STARTUP_TMP="$(mktemp)"
trap 'rm -f "${STARTUP_TMP}"' EXIT

cat > "${STARTUP_TMP}" <<EOF
#!/usr/bin/env bash
set -euo pipefail
export USER="root"
export HOME="/root"
export DEBIAN_FRONTEND=noninteractive

INSTALL_DIR="/opt/send2gcs"
APP_PORT="${PORT}"
AUTH_USER="${AUTH_USER}"
PROJECT_ID="${PROJECT_ID}"
SECRET_NAME="${SECRET_NAME}"
REPO_URL="${REPO_URL}"
REPO_REF="${REPO_REF}"

apt-get update -qq
apt-get install -y -qq ca-certificates curl git python3 python3-pip python3-venv

# Fetch Web UI passphrase from Secret Manager via GCE metadata token (never stored in metadata)
ACCESS_TOKEN="\$(curl -sf -H "Metadata-Flavor: Google" \
  "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token" \
  | python3 -c 'import sys, json; print(json.load(sys.stdin)["access_token"])')"

AUTH_PASS="\$(curl -sf -H "Authorization: Bearer \${ACCESS_TOKEN}" \
  "https://secretmanager.googleapis.com/v1/projects/\${PROJECT_ID}/secrets/\${SECRET_NAME}/versions/latest:access" \
  | python3 -c 'import sys, json, base64; print(base64.b64decode(json.load(sys.stdin)["payload"]["data"]).decode())')"
unset ACCESS_TOKEN

if [[ -z "\${AUTH_PASS}" ]]; then
  echo "[send2gcs-startup] ERROR: Failed to retrieve passphrase from Secret Manager" >&2
  exit 1
fi

mkdir -p /opt
if [[ -d "\${INSTALL_DIR}/.git" ]]; then
  git -C "\${INSTALL_DIR}" fetch origin
  git -C "\${INSTALL_DIR}" reset --hard "origin/\${REPO_REF}"
else
  rm -rf "\${INSTALL_DIR}"
  git clone --branch "\${REPO_REF}" "\${REPO_URL}" "\${INSTALL_DIR}"
fi

chmod +x "\${INSTALL_DIR}/install.sh"
"\${INSTALL_DIR}/install.sh" \
  --install-dir "\${INSTALL_DIR}" \
  --port "\${APP_PORT}" \
  --auth-user "\${AUTH_USER}"

# Seed/rotate passphrase directly in SQLite DB (never passed via CLI argv or systemd unit)
AUTH_PASS="\${AUTH_PASS}" AUTH_USER="\${AUTH_USER}" "\${INSTALL_DIR}/.venv/bin/python" - <<'PY'
import os, secrets, sys, time
sys.path.insert(0, "/opt/send2gcs")
from database import StateDB

db = StateDB("/opt/send2gcs/data/state.db")
user = os.environ["AUTH_USER"]
pw = os.environ["AUTH_PASS"]
salt = secrets.token_hex(16)
pw_hash = db._hash_password(pw, salt)
with db.transaction() as conn:
    conn.execute("DELETE FROM sessions WHERE username = ?", (user,))
    conn.execute(
        "INSERT INTO users(username, salt, password_hash, created_at) VALUES (?, ?, ?, ?) "
        "ON CONFLICT(username) DO UPDATE SET salt=excluded.salt, password_hash=excluded.password_hash",
        (user, salt, pw_hash, time.time()),
    )
PY
unset AUTH_PASS

# Strip default password line from systemd unit file
if [[ -f /etc/systemd/system/send2gcs.service ]]; then
  sed -i '/^Environment=DASH_AUTH_PASSWORD=/d' /etc/systemd/system/send2gcs.service
  systemctl daemon-reload
  systemctl restart send2gcs
  sleep 2
fi

touch "\${INSTALL_DIR}/.installed_ok"

echo "=== SEND2GCS VERIFY ==="
git -C "\${INSTALL_DIR}" log -n 1 --oneline
systemctl is-active send2gcs
curl -sf "http://127.0.0.1:\${APP_PORT}/api/health"
echo ""
echo "=== SEND2GCS READY ==="
EOF

# ------------------------------------------------------------------------------
# 5. Create or Update Compute Engine VM
# ------------------------------------------------------------------------------
if gcloud compute instances describe "${VM_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  log "Updating existing VM '${VM_NAME}' (${ZONE}) with IAP tag and startup script..."
  gcloud compute instances add-tags "${VM_NAME}" \
    --zone="${ZONE}" \
    --project="${PROJECT_ID}" \
    --tags="${IAP_TAG}" \
    --quiet
  gcloud compute instances add-metadata "${VM_NAME}" \
    --zone="${ZONE}" \
    --project="${PROJECT_ID}" \
    --metadata=enable-oslogin=TRUE \
    --metadata-from-file=startup-script="${STARTUP_TMP}" \
    --quiet
  log "Resetting '${VM_NAME}' to apply startup script..."
  gcloud compute instances reset "${VM_NAME}" \
    --zone="${ZONE}" \
    --project="${PROJECT_ID}" \
    --quiet
  ok "VM '${VM_NAME}' updated and reset."
else
  log "Creating private VM '${VM_NAME}' (${MACHINE_TYPE} in ${ZONE})..."
  gcloud compute instances create "${VM_NAME}" \
    --project="${PROJECT_ID}" \
    --zone="${ZONE}" \
    --machine-type="${MACHINE_TYPE}" \
    --image-family=debian-12 \
    --image-project=debian-cloud \
    --boot-disk-size="${DISK_SIZE}" \
    --boot-disk-type="${DISK_TYPE}" \
    --subnet="${SUBNET}" \
    --no-address \
    --tags="allow-iap-ssh,${IAP_TAG}" \
    --shielded-secure-boot \
    --shielded-vtpm \
    --shielded-integrity-monitoring \
    --service-account="${SERVICE_ACCOUNT}" \
    --scopes=https://www.googleapis.com/auth/cloud-platform \
    --metadata=enable-oslogin=TRUE \
    --metadata-from-file=startup-script="${STARTUP_TMP}" \
    --quiet
  ok "VM '${VM_NAME}' created."
fi

echo ""
ok "Deployment triggered for '${VM_NAME}'."
echo "  Retrieve Web UI passphrase (${AUTH_USER}):"
echo "    gcloud secrets versions access latest --secret=${SECRET_NAME} --project=${PROJECT_ID}"
echo ""
echo "  Open direct IAP tunnel to Web UI (http://localhost:${PORT}):"
echo "    gcloud compute start-iap-tunnel ${VM_NAME} ${PORT} --local-host-port=localhost:${PORT} --zone=${ZONE} --project=${PROJECT_ID}"
echo ""
echo "  (Alternative IAP SSH tunnel):"
echo "    gcloud compute ssh ${VM_NAME} --zone=${ZONE} --project=${PROJECT_ID} --tunnel-through-iap -- -L ${PORT}:localhost:${PORT}"

if [[ "${START_TUNNEL}" -eq 1 ]]; then
  echo ""
  log "Starting IAP tunnel on http://localhost:${PORT} (Ctrl+C to stop)..."
  exec gcloud compute start-iap-tunnel "${VM_NAME}" "${PORT}" \
    --local-host-port="localhost:${PORT}" \
    --zone="${ZONE}" \
    --project="${PROJECT_ID}"
fi
