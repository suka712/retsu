package server

import (
	"context"
	"crypto/subtle"
	"net/http"
	"strings"

	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Tokens say who may do what. An empty one lets nobody in, except that with no
// Admin token the API is open to all.
type Tokens struct {
	Admin   string // everything
	Worker  string // only what producers and workers need
	Metrics string // GET /metrics, which is open to all without it
}

// workerMethods are the calls that a worker token allows: enough for Enqueue and
// Worker in the Go client, which also asks for the members to find the leader.
var workerMethods = map[string]bool{
	pb.Retsu_Enqueue_FullMethodName:       true,
	pb.Retsu_Lease_FullMethodName:         true,
	pb.Retsu_Settle_FullMethodName:        true,
	pb.Retsu_ClusterStatus_FullMethodName: true,
}

func same(got, want string) bool {
	return want != "" && subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func (t Tokens) check(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	got := ""
	if h := metadata.ValueFromIncomingContext(ctx, "authorization"); len(h) == 1 {
		got, _ = strings.CutPrefix(h[0], "Bearer ")
	}
	switch {
	case same(got, t.Admin):
	case !same(got, t.Worker):
		return nil, status.Error(codes.Unauthenticated, "missing or wrong token")
	case !workerMethods[info.FullMethod]:
		return nil, status.Error(codes.PermissionDenied, "a worker token may only enqueue and run jobs; this needs the admin token")
	}
	return next(ctx, req)
}

// login asks for the metrics token, either as a bearer token or, for browsers, as
// the password of any user.
func (t Tokens) login(h http.Handler) http.Handler {
	if t.Metrics == "" {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bearer, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		_, password, _ := r.BasicAuth()
		if !same(bearer, t.Metrics) && !same(password, t.Metrics) {
			w.Header().Set("WWW-Authenticate", `Basic realm="retsu"`)
			http.Error(w, "missing or wrong token", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}
