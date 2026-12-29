package chaos

import (
	"context"
	"flag"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/suka712/retsu"
	"google.golang.org/grpc/credentials"
)

var deployed = flag.String("chaos.deployed", "", "comma-separated ssh hosts (or \"local\") running a cluster from scripts/deploy.sh, for TestDeployed")

// TestDeployed breaks a real cluster on separate machines. It takes RETSU_ADDRS,
// RETSU_CA and RETSU_TOKEN like the CLI, leaves a "chaos" queue behind, and needs
// one that has not been used: run it before anything depends on the cluster.
func TestDeployed(t *testing.T) {
	if *deployed == "" {
		t.Skip("set -chaos.deployed to run")
	}
	hosts := strings.Split(*deployed, ",")
	creds, err := credentials.NewClientTLSFromFile(os.Getenv("RETSU_CA"), "")
	if err != nil {
		t.Fatal(err)
	}
	signal := func(host, sig string) {
		script := "systemctl --user kill -s " + sig + " retsu 2>/dev/null || launchctl kill " + sig + " gui/$(id -u)/com.github.suka712.retsu"
		cmd := exec.Command("ssh", "-o", "BatchMode=yes", host, "sh -c '"+script+"'")
		if host == "local" {
			cmd = exec.Command("sh", "-c", script)
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("%s on %s: %v\n%s", sig, host, err, out)
		}
	}
	opts := []retsu.Option{retsu.WithTLS(creds), retsu.WithToken(os.Getenv("RETSU_TOKEN"))}
	addrs := strings.Split(os.Getenv("RETSU_ADDRS"), ",")
	admin, err := retsu.Dial(addrs, opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	// The leader's host: hosts and RETSU_ADDRS are in the same order.
	leader := func() string {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		st, err := admin.Cluster(ctx)
		if err != nil {
			t.Fatal("no leader: ", err)
		}
		for _, n := range st.Nodes {
			for i, a := range addrs {
				if n.Leader && n.ApiAddr == a {
					return hosts[i]
				}
			}
		}
		return hosts[0] // between leaders; any node will do
	}
	leader()

	w := startWorkload(t, addrs, false, opts...)
	settle := func() { time.Sleep(5 * time.Second) } // supervisors wait before restarting
	nemesis(t, *chaosTime, map[string]func(*rand.Rand){
		"kill leader": func(*rand.Rand) { signal(leader(), "KILL"); settle() },
		"kill any":    func(r *rand.Rand) { signal(hosts[r.IntN(len(hosts))], "KILL"); settle() },
		"kill everyone": func(*rand.Rand) {
			for _, h := range hosts {
				signal(h, "KILL")
			}
			settle()
		},
		"freeze leader": func(r *rand.Rand) {
			h := leader()
			signal(h, "STOP")
			time.Sleep(time.Second + time.Duration(r.IntN(3000))*time.Millisecond)
			signal(h, "CONT")
		},
	})
	w.finish()
}
