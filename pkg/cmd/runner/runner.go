/*
Copyright 2025 The OpenCIDN Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package runner

import (
	"fmt"
	"net"
	"time"

	"context"

	"github.com/OpenCIDN/cidn/pkg/clientset/versioned"
	"github.com/OpenCIDN/cidn/pkg/internal/schedule"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
	"github.com/OpenCIDN/cidn/pkg/runner"
	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/connrotation"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/klog/v2"
)

type flagpole struct {
	Kubeconfig            string
	Master                string
	InsecureSkipTLSVerify bool
	Duration              time.Duration
	UpdateDuration        time.Duration
	HeartbeatDuration     time.Duration
	HandlerName           string
	Concurrency           int
	LightConcurrency      int
	Bandwidth             string
}

func NewRunnerCommand(ctx context.Context) *cobra.Command {
	flags := &flagpole{
		UpdateDuration:    5 * time.Second,
		HeartbeatDuration: 10 * time.Second,
		Concurrency:       3,
		LightConcurrency:  8,
	}
	cmd := &cobra.Command{
		Use:   "runner",
		Short: "Run the chunk runner",
		RunE: func(cmd *cobra.Command, args []string) error {
			if flags.HandlerName == "" {
				ident, err := utils.Identity()
				if err != nil {
					return fmt.Errorf("error getting identity: %v", err)
				}
				flags.HandlerName = ident
			}
			if err := schedule.CheckHeartbeatInterval(flags.HeartbeatDuration); err != nil {
				return fmt.Errorf("invalid --heartbeat-duration: %v", err)
			}
			var config *rest.Config
			var err error
			if flags.Kubeconfig != "" || flags.Master != "" {
				config, err = clientcmd.BuildConfigFromFlags(flags.Master, flags.Kubeconfig)
			} else {
				config, err = rest.InClusterConfig()
			}
			if err != nil {
				return fmt.Errorf("error getting config: %v", err)
			}
			config.TLSClientConfig.Insecure = flags.InsecureSkipTLSVerify
			config.RateLimiter = flowcontrol.NewFakeAlwaysRateLimiter()
			// A dialer the runner can drop every connection of, as a kubelet does when
			// its heartbeat gets no answer.
			dialer := connrotation.NewDialer((&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext)
			config.Dial = dialer.DialContext

			clientset, err := versioned.NewForConfig(config)
			if err != nil {
				return fmt.Errorf("error creating clientset: %v", err)
			}

			ident := "runner-" + flags.HandlerName
			klog.Infof("Starting runner with identity: %s for duration: %v", ident, flags.Duration)

			var bandwidth int64
			if flags.Bandwidth != "" {
				q, err := resource.ParseQuantity(flags.Bandwidth)
				if err != nil || q.Sign() < 0 {
					return fmt.Errorf("invalid --bandwidth %q: want bytes per second, like 100Mi", flags.Bandwidth)
				}
				bandwidth = q.Value()
			}
			runner := runner.NewRunner(ident, clientset, flags.UpdateDuration, flags.HeartbeatDuration, flags.Concurrency, flags.LightConcurrency, bandwidth, dialer.CloseAll)

			err = runner.Start(ctx)
			if err != nil {
				return fmt.Errorf("error running runner: %v", err)
			}

			if flags.Duration > 0 {
				durationCtx, cancel := context.WithTimeout(ctx, flags.Duration)
				defer cancel()
				<-durationCtx.Done()
			} else {
				<-ctx.Done()
			}

			return runner.Shutdown(context.Background())
		},
	}

	cmd.Flags().StringVar(&flags.Kubeconfig, "kubeconfig", flags.Kubeconfig, "Path to the kubeconfig file to use")
	cmd.Flags().StringVar(&flags.Master, "master", flags.Master, "The address of the Kubernetes API server")
	cmd.Flags().BoolVar(&flags.InsecureSkipTLSVerify, "insecure-skip-tls-verify", flags.InsecureSkipTLSVerify, "If true, the server's certificate will not be checked for validity. This will make your HTTPS connections insecure")
	cmd.Flags().DurationVar(&flags.Duration, "duration", flags.Duration, "Duration for which the runner should run (e.g., 5m, 1h). If 0, runs indefinitely until context cancellation")
	cmd.Flags().DurationVar(&flags.UpdateDuration, "update-duration", flags.UpdateDuration, "Duration between updating the progress of running chunks; the runner heartbeat, not the progress, tells a controller the runner is alive")
	cmd.Flags().DurationVar(&flags.HeartbeatDuration, "heartbeat-duration", flags.HeartbeatDuration, "Duration between reporting the runner to the apiserver; a controller assigns chunks to runners that report themselves, and takes one silent for 40s as gone, so at most 13s")
	cmd.Flags().StringVar(&flags.HandlerName, "handler-name", flags.HandlerName, "Name of the chunk handler to use")
	cmd.Flags().IntVar(&flags.Concurrency, "concurrency", flags.Concurrency, "Number of concurrent chunk processors")
	cmd.Flags().StringVar(&flags.Bandwidth, "bandwidth", flags.Bandwidth, "Bytes per second the runner can download, like 100Mi or 1G; reported as capacity so a controller stops assigning transfers to a runner already using it. Empty leaves it unknown")
	cmd.Flags().IntVar(&flags.LightConcurrency, "light-concurrency", flags.LightConcurrency, "Number of concurrent chunks without a destination, such as bearer tokens and HEAD probes, run apart from --concurrency; 0 runs them within --concurrency")
	return cmd
}
