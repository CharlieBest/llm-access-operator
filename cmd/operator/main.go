// Command operator runs the controllers.
package main

import (
	"flag"
	"os"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/CharlieBest/llm-access-operator/internal/controller"
)

func main() {
	ns := flag.String("namespace", os.Getenv("POD_NAMESPACE"), "namespace of the operator, gateway and provider keys")
	url := flag.String("gateway-url", "http://llm-gateway.llm-system.svc:8080/v1", "address given to applications")
	usage := flag.String("usage-url", "http://llm-gateway-admin.llm-system.svc:9090/usage", "where to read spend")
	poll := flag.Duration("poll", 15*time.Second, "how often to read spend")
	leader := flag.Bool("leader-elect", true, "allow several replicas, one active")
	flag.Parse()
	ctrl.SetLogger(zap.New())
	log := ctrl.Log.WithName("setup")
	if *ns == "" {
		log.Info("set -namespace or POD_NAMESPACE")
		os.Exit(1)
	}
	mgr, err := controller.New(ctrl.GetConfigOrDie(), controller.Options{Namespace: *ns, GatewayURL: *url, UsageURL: *usage,
		PollEvery: *poll, Now: time.Now, Manager: ctrl.Options{LeaderElection: *leader, LeaderElectionID: "llm-access-operator",
			LeaderElectionNamespace: *ns, HealthProbeBindAddress: ":8081", Metrics: server.Options{BindAddress: ":8080"}}})
	if err == nil {
		err = mgr.AddHealthzCheck("ping", healthz.Ping)
	}
	if err == nil {
		err = mgr.Start(ctrl.SetupSignalHandler())
	}
	if err != nil {
		log.Error(err, "operator stopped")
		os.Exit(1)
	}
}
