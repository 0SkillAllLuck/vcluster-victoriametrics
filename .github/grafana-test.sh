# Source in the test step so the disposable container lives only for that step.
work=$(mktemp -d)
curl -fsSL --retry 3 --max-time 60 \
  'https://grafana.com/api/plugins/victoriametrics-logs-datasource/versions/0.30.1/download?os=linux&arch=amd64' \
  -o "$work/logs.zip"
echo "d5da774cd57e5f21688f3cda3eb5aac159353a32c4edbd8bee3af013e27cb991  $work/logs.zip" | sha256sum -c -
unzip -q "$work/logs.zip" -d "$work"
TEST_GRAFANA_PASSWORD=$(openssl rand -hex 24)
export TEST_GRAFANA_PASSWORD TEST_SIGNALS=true
container=$(docker run -d --rm -p 127.0.0.1::3000 \
  -e GF_SECURITY_ADMIN_PASSWORD="$TEST_GRAFANA_PASSWORD" \
  -e GF_AUTH_PROXY_ENABLED=true -e GF_AUTH_PROXY_HEADER_NAME=Remote-User \
  -e GF_AUTH_PROXY_AUTO_SIGN_UP=false -e GF_USERS_AUTO_ASSIGN_ORG_ROLE=None \
  -e GF_ANALYTICS_REPORTING_ENABLED=false \
  -v "$work/victoriametrics-logs-datasource:/var/lib/grafana/plugins/victoriametrics-logs-datasource:ro" \
  grafana/grafana:13.2.3-distroless@sha256:202e5d5b3f8499e70ccac7991eea6d7da72d2790eb2e0597e7987acf724e7180)
trap 'docker stop "$container" >/dev/null' EXIT
TEST_GRAFANA_PORT=$(docker port "$container" 3000/tcp | cut -d: -f2)
export TEST_GRAFANA_PORT
curl -fsS --retry 30 --retry-all-errors --retry-delay 1 --max-time 3 \
  "http://127.0.0.1:$TEST_GRAFANA_PORT/api/health"
