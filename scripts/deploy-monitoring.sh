#!/bin/sh
# Installs Prometheus and Grafana as systemd user services on one Linux x86-64
# node of deploy/cluster.env. usage: scripts/deploy-monitoring.sh NODE_ID
set -eu
cd "$(dirname "$0")/.."
umask 077
. deploy/cluster.env
GRAFANA_PORT=${GRAFANA_PORT:-7403}
nodes=$(printf '%s\n' "$NODES" | grep -v '^ *$')
# shellcheck disable=SC2046
set -- $(printf '%s\n' "$nodes" | awk -v id="${1:?node id}" '$1 == id')
[ $# = 3 ] || { echo "no such node" >&2; exit 1; }
host=$2 ip=$3
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

{
	echo "global: {scrape_interval: 15s}"
	echo "scrape_configs:"
	echo "  - job_name: retsu"
	if [ -s deploy/secrets/metrics-token ]; then
		echo "    authorization: {credentials_file: metrics-token}"
	fi
	echo "    static_configs:"
	printf '%s\n' "$nodes" | while read -r id _ addr; do
		echo "      - {targets: ['$addr:$HTTP_PORT'], labels: {node: $id}}"
	done
} >"$work/prometheus.yml"
if [ -s deploy/secrets/metrics-token ]; then cp deploy/secrets/metrics-token "$work"; fi
cat >"$work/grafana.ini" <<INI
[paths]
data = ../grafana-data
logs = ../grafana-data/log
plugins = ../grafana-data/plugins
provisioning = ../provisioning
[server]
http_addr = $ip
http_port = $GRAFANA_PORT
[security]
admin_password = \$__file{grafana-password}
[users]
allow_sign_up = false
[analytics]
reporting_enabled = false
check_for_updates = false
check_for_plugin_updates = false
[dashboards]
default_home_dashboard_path = dashboards/retsu.json
INI
mkdir -p "$work/provisioning/datasources" "$work/provisioning/dashboards" "$work/dashboards"
echo '{apiVersion: 1, datasources: [{name: Prometheus, uid: retsu, type: prometheus, access: proxy, url: "http://127.0.0.1:9090", isDefault: true}]}' >"$work/provisioning/datasources/retsu.yaml"
echo '{apiVersion: 1, providers: [{name: retsu, type: file, options: {path: dashboards}}]}' >"$work/provisioning/dashboards/retsu.yaml"
python3 deploy/monitoring/dashboard.py >"$work/dashboards/retsu.json"
cp deploy/monitoring/prometheus.service deploy/monitoring/grafana.service "$work"
cat >"$work/install" <<'INSTALL'
set -eu
umask 077
prom=prometheus-3.17.0.linux-amd64.tar.gz
prom_url=https://github.com/prometheus/prometheus/releases/download/v3.17.0
graf_url=https://dl.grafana.com/grafana/release/13.4.1/grafana_13.4.1_50820429376_linux_amd64.tar.gz
graf_sum=b5b19a018c5cd20bb94b6fdbe248a1572a04a51b060e9cf4ee16275ccc8f32ba
unpack() { # NAME ARCHIVE
	rm -rf "$1.new" && mkdir "$1.new" && tar -xzf "$2" -C "$1.new" --strip-components=1
	rm -rf "$1" && mv "$1.new" "$1" && rm "$2"
}
if [ ! -x prometheus/prometheus ]; then
	curl -fsSLO "$prom_url/$prom"
	curl -fsSL "$prom_url/sha256sums.txt" | grep " $prom\$" | sha256sum -c
	unpack prometheus "$prom"
fi
if [ ! -x grafana/bin/grafana ]; then
	curl -fsSL -o grafana.tar.gz "$graf_url"
	echo "$graf_sum  grafana.tar.gz" | sha256sum -c
	unpack grafana grafana.tar.gz
fi
[ -s grafana-password ] || openssl rand -hex 16 >grafana-password
mkdir -p "$HOME/.config/systemd/user" grafana-data
mv prometheus.service "$HOME/.config/systemd/user/retsu-prometheus.service"
mv grafana.service "$HOME/.config/systemd/user/retsu-grafana.service"
systemctl --user daemon-reload
systemctl --user enable -q retsu-prometheus retsu-grafana
systemctl --user restart retsu-prometheus retsu-grafana
rm install
INSTALL
remote='umask 077; mkdir -p "$HOME/.local/share/retsu-monitoring" && cd "$HOME/.local/share/retsu-monitoring" && tar -xf - && sh ./install'
if [ "$host" = local ]; then
	tar -cf - -C "$work" . | sh -c "$remote"
else
	tar -cf - -C "$work" . | ssh -o BatchMode=yes "$host" "sh -c '$remote'"
fi
i=0
until curl -sf -m 2 "http://$ip:$GRAFANA_PORT/api/health" >/dev/null; do
	i=$((i + 1))
	[ $i -lt 90 ] || { echo "grafana did not start; see journalctl --user -u retsu-grafana" >&2; exit 1; }
	sleep 1
done
echo "http://$ip:$GRAFANA_PORT  user admin, password in ~/.local/share/retsu-monitoring/grafana-password on that machine"
