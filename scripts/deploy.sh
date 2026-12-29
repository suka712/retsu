#!/bin/sh
# Installs or upgrades the cluster described in deploy/cluster.env, one node at a
# time, as user services: systemd on Linux, launchd on macOS. Certificates and
# tokens are made on the first run and kept in deploy/secrets: "token" may do
# anything, "worker-token" only enqueue and run jobs, "metrics-token" read /metrics.
set -eu
cd "$(dirname "$0")/.."
umask 077
. deploy/cluster.env
secrets=deploy/secrets
mkdir -p "$secrets"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

nodes() { printf '%s\n' "$NODES" | grep -v '^ *$'; }
on() { # on HOST COMMAND, run with sh there
	if [ "$1" = local ]; then sh -c "$2"; else ssh -o BatchMode=yes "$1" "sh -c '$2'" </dev/null; fi
}

go build -o bin/retsu ./cmd/retsu
for t in token worker-token metrics-token; do
	[ -s "$secrets/$t" ] || openssl rand -hex 32 >"$secrets/$t"
done
peers=$(nodes | while read -r id _ ip; do printf ' -peer %s=%s:%s/%s:%s' "$id" "$ip" "$RAFT_PORT" "$ip" "$API_PORT"; done)
nodes | while read -r id _ ip; do
	[ -e "$secrets/$id.crt" ] || bin/retsu certs -dir "$secrets" "$id=$ip"
done

# Read the list on descriptor 3, so nothing in the loop can swallow it.
nodes >"$work/nodes"
while read -r id host ip <&3; do
	echo "== $id on $host"
	platform=$(on "$host" "uname -sm")
	case $platform in
	"Linux x86_64") os=linux arch=amd64 ;;
	"Linux aarch64") os=linux arch=arm64 ;;
	"Darwin arm64") os=darwin arch=arm64 ;;
	"Darwin x86_64") os=darwin arch=amd64 ;;
	*) echo "unsupported platform: $platform" >&2; exit 1 ;;
	esac
	pkg=$work/$id
	mkdir "$pkg"
	CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath -o "$pkg/retsu" ./cmd/retsu
	cp "$secrets/ca.crt" "$secrets/token" "$secrets/worker-token" "$secrets/metrics-token" "$pkg"
	cp "$secrets/$id.crt" "$pkg/node.crt"
	cp "$secrets/$id.key" "$pkg/node.key"
	cp deploy/retsu.service deploy/com.github.suka712.retsu.plist "$pkg"
	cat >"$pkg/run" <<RUN
#!/bin/sh
# Written by scripts/deploy.sh.
cd "\$(dirname "\$0")"
RETSU_TOKEN=\$(cat token) RETSU_WORKER_TOKEN=\$(cat worker-token) RETSU_METRICS_TOKEN=\$(cat metrics-token) \\
	exec ./retsu server -id $id -data data \\
	-raft $ip:$RAFT_PORT -api $ip:$API_PORT -http $ip:$HTTP_PORT \\
	-tls-cert node.crt -tls-key node.key \\
	-raft-ca ca.crt -raft-cert node.crt -raft-key node.key \\
	$peers
RUN
	chmod 700 "$pkg/run"

	# Unpacking replaces files rather than writing into the running binary.
	unpack='umask 077; d=$HOME/.local/share/retsu; mkdir -p "$d/new" && tar -xf - -C "$d/new" && mv "$d/new/"* "$d/" && rmdir "$d/new"'
	if [ "$host" = local ]; then
		tar -cf - -C "$pkg" . | sh -c "$unpack"
	else
		tar -cf - -C "$pkg" . | ssh -o BatchMode=yes "$host" "sh -c '$unpack'"
	fi
	if [ "$os" = linux ]; then
		on "$host" 'mkdir -p "$HOME/.config/systemd/user" && mv "$HOME/.local/share/retsu/retsu.service" "$HOME/.config/systemd/user/" && rm -f "$HOME/.local/share/retsu/"*.plist && systemctl --user daemon-reload && systemctl --user enable -q retsu && systemctl --user restart retsu'
	else
		on "$host" 'l=com.github.suka712.retsu; p="$HOME/Library/LaunchAgents/$l.plist"; mkdir -p "$HOME/Library/LaunchAgents"; rm -f "$HOME/.local/share/retsu/retsu.service"; mv "$HOME/.local/share/retsu/$l.plist" "$p"; launchctl bootout "gui/$(id -u)/$l" 2>/dev/null && sleep 1; for i in 1 2 3 4 5; do launchctl bootstrap "gui/$(id -u)" "$p" && exit 0; sleep 1; done; exit 1'
	fi

	# Go on only when this node is back, or two could be down at once. In a new
	# cluster the first node has no majority yet, so being up is enough.
	i=0
	until curl -sf -m 2 "http://$ip:$HTTP_PORT/healthz" >/dev/null; do
		i=$((i + 1))
		[ $i -lt 30 ] || { echo "$id did not start" >&2; exit 1; }
		sleep 1
	done
	sleep 3
done 3<"$work/nodes"

first=$(head -1 "$work/nodes" | awk '{print $3}')
RETSU_ADDRS=$first:$API_PORT RETSU_CA=$secrets/ca.crt RETSU_TOKEN=$(cat "$secrets/token") bin/retsu cluster
