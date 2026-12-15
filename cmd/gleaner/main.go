package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Alhamdulillah-R/gleaner/agent"
	"github.com/Alhamdulillah-R/gleaner/brain"
	"github.com/Alhamdulillah-R/gleaner/certs"
	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/gateway"
	"github.com/Alhamdulillah-R/gleaner/spot"
	"github.com/Alhamdulillah-R/gleaner/wire"

	_ "github.com/Alhamdulillah-R/gleaner/cloud/alicloud"
	_ "github.com/Alhamdulillah-R/gleaner/cloud/local"
	_ "github.com/Alhamdulillah-R/gleaner/optimizer/cost"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "brain":
		err = runBrain(ctx, os.Args[2:])
	case "gateway":
		err = runGateway(ctx, os.Args[2:])
	case "agent":
		err = runAgent(ctx, os.Args[2:])
	case "node":
		err = runNode(ctx, os.Args[2:])
	case "standalone":
		err = runStandalone(ctx, os.Args[2:])
	case "cert":
		err = runCert(os.Args[2:])
	case "spot":
		err = runSpot(ctx, os.Args[2:])
	case "forward":
		err = runForward(ctx, os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}

	if err != nil {
		log.Printf("[Error] %v", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  gleaner brain   -config brain.json
  gleaner gateway -config gateway.json
  gleaner gateway -state-dir /var/lib/gleaner   (a gateway imported from the console)
  gleaner standalone -config standalone.json   (brain and gateway in one process)
  gleaner agent   -driver <cloud driver>
  gleaner node    -driver <cloud driver>   (boot entry of the worker image, runs the agent)
  gleaner cert    -hosts <ip or name>[,...] -cert brain.crt -key brain.key
  gleaner spot    -config spot.json   (temporary spot machines over MCP, without brain or gateway)
  gleaner forward -token-file gleaner.token -listen 127.0.0.1:13389 <slot name>:<port>   (local port to a slot through gleaner spot)`)
}

/**
 * runForward 把本地端口经 gleaner spot 的中转接到一台 slot 上, 比如给 mstsc 连 Windows slot 的 3389。
 */
func runForward(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("forward", flag.ExitOnError)
	server := fs.String("server", "http://100.81.231.125:17670", "gleaner spot address")
	tokenFile := fs.String("token-file", "", "file holding the gleaner spot token")
	listen := fs.String("listen", "127.0.0.1:13389", "local address to listen on")
	err := fs.Parse(args)
	if err != nil {
		return err
	}
	if fs.NArg() != 1 || *tokenFile == "" {
		return errors.New("forward: usage: gleaner forward -token-file <file> [-listen addr] <slot name>:<port>")
	}

	raw, err := os.ReadFile(*tokenFile)
	if err != nil {
		return fmt.Errorf("forward: read token: %w", err)
	}
	return spot.Forward(ctx, *server, strings.TrimSpace(string(raw)), *listen, fs.Arg(0))
}

/**
 * runSpot 跑开临时 spot 机器的服务, 不依赖 brain 和 gateway。
 */
func runSpot(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("spot", flag.ExitOnError)
	configPath := fs.String("config", "spot.json", "spot config file")
	err := fs.Parse(args)
	if err != nil {
		return err
	}

	cfg, err := spot.LoadConfig(*configPath)
	if err != nil {
		return err
	}

	s, err := spot.New(ctx, cfg)
	if err != nil {
		return err
	}
	return s.Run(ctx)
}

/**
 * runNode 是 brain 做的镜像里的开机入口, UserData 的角色是 agent 时跑 agent。
 */
func runNode(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("node", flag.ExitOnError)
	driver := fs.String("driver", "", "cloud driver this instance runs on")
	// 镜像里的开机命令带着它, 改命令要重做所有镜像, 所以照收不用
	_ = fs.String("state-dir", "/var/lib/gleaner", "unused, accepted because worker images pass it")
	err := fs.Parse(args)
	if err != nil {
		return err
	}
	if *driver == "" {
		return errors.New("node: -driver is required")
	}

	md, err := cloud.OpenMetadata(*driver)
	if err != nil {
		return err
	}
	raw, err := md.UserData(ctx)
	if err != nil {
		return err
	}

	var role wire.NodeRole
	err = json.Unmarshal([]byte(raw), &role)
	if err != nil {
		return fmt.Errorf("node: decode user data: %w", err)
	}

	if role.Role != wire.RoleAgent {
		return fmt.Errorf("node: user data has unknown role %q", role.Role)
	}
	return agent.Run(ctx, *driver)
}

/**
 * runStandalone 在一个进程里跑 brain 和本地域的 gateway, 给单地域部署用。
 */
func runStandalone(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("standalone", flag.ExitOnError)
	configPath := fs.String("config", "standalone.json", "standalone config file")
	err := fs.Parse(args)
	if err != nil {
		return err
	}

	raw, err := os.ReadFile(*configPath)
	if err != nil {
		return fmt.Errorf("standalone: read config: %w", err)
	}

	var cfg struct {
		Brain   brain.Config   `json:"brain"`
		Gateway gateway.Config `json:"gateway"`
	}
	err = json.Unmarshal(raw, &cfg)
	if err != nil {
		return fmt.Errorf("standalone: parse config %s: %w", *configPath, err)
	}

	err = cfg.Brain.Validate()
	if err != nil {
		return err
	}

	// gateway 连 brain 的地址、密钥和证书指纹都从 brain 的配置推出来
	gw := cfg.Gateway
	if gw.Brain != "" || gw.Secret != "" || gw.BrainCertSHA256 != "" {
		return errors.New("standalone: leave gateway.brain, gateway.secret and gateway.brain_cert_sha256 empty, they come from the brain section")
	}

	host, port, err := net.SplitHostPort(cfg.Brain.Listen)
	if err != nil {
		return fmt.Errorf("standalone: brain.listen %q: %w", cfg.Brain.Listen, err)
	}
	ip := net.ParseIP(host)
	if host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}

	gw.Brain = "http://" + net.JoinHostPort(host, port)
	gw.Secret = cfg.Brain.GatewaySecret
	if cfg.Brain.TLS != nil {
		gw.Brain = "https://" + net.JoinHostPort(host, port)
		gw.BrainCertSHA256, err = certs.FileFingerprint(cfg.Brain.TLS.CertFile)
		if err != nil {
			return err
		}
	}

	err = gw.Validate()
	if err != nil {
		return err
	}

	b, err := brain.New(ctx, &cfg.Brain)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	brainErr := make(chan error, 1)
	gatewayErr := make(chan error, 1)
	go func() { brainErr <- b.Run(ctx) }()
	go func() { gatewayErr <- gateway.New(&gw).Run(ctx) }()

	// 任何一边退出就停掉另一边
	var first, second error
	select {
	case first = <-brainErr:
		cancel()
		second = <-gatewayErr
	case first = <-gatewayErr:
		cancel()
		second = <-brainErr
	}
	return errors.Join(first, second)
}

/**
 * runCert 给 brain 生成自签证书, 打印 gateway 要填的指纹。
 */
func runCert(args []string) error {
	fs := flag.NewFlagSet("cert", flag.ExitOnError)
	hosts := fs.String("hosts", "", "comma separated IPs and names the brain is reached at")
	certPath := fs.String("cert", "brain.crt", "certificate output file")
	keyPath := fs.String("key", "brain.key", "private key output file")
	err := fs.Parse(args)
	if err != nil {
		return err
	}
	if *hosts == "" {
		return fmt.Errorf("cert: -hosts is required")
	}

	fingerprint, err := certs.Generate(strings.Split(*hosts, ","), *certPath, *keyPath)
	if err != nil {
		return err
	}

	fmt.Printf("wrote %s and %s\nbrain_cert_sha256: %s\n", *certPath, *keyPath, fingerprint)
	return nil
}

func runBrain(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("brain", flag.ExitOnError)
	configPath := fs.String("config", "brain.json", "brain config file")
	err := fs.Parse(args)
	if err != nil {
		return err
	}

	cfg, err := brain.LoadConfig(*configPath)
	if err != nil {
		return err
	}

	b, err := brain.New(ctx, cfg)
	if err != nil {
		return err
	}
	return b.Run(ctx)
}

func runGateway(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("gateway", flag.ExitOnError)
	configPath := fs.String("config", "", "gateway config file")
	stateDir := fs.String("state-dir", "", "state directory of a gateway imported from the console, holding join.json")
	err := fs.Parse(args)
	if err != nil {
		return err
	}
	if (*configPath == "") == (*stateDir == "") {
		return errors.New("gateway: give exactly one of -config and -state-dir")
	}
	if *stateDir != "" {
		return gateway.RunJoined(ctx, *stateDir)
	}

	cfg, err := gateway.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	return gateway.New(cfg).Run(ctx)
}

func runAgent(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("agent", flag.ExitOnError)
	driver := fs.String("driver", "", "cloud driver this instance runs on")
	err := fs.Parse(args)
	if err != nil {
		return err
	}
	if *driver == "" {
		return fmt.Errorf("agent: -driver is required")
	}
	return agent.Run(ctx, *driver)
}
