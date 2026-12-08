package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Alhamdulillah-R/gleaner/gen/gleanerv1"
	"github.com/Alhamdulillah-R/gleaner/wire"
)

// 一次请求和响应的上限
const maxMessageBytes = 64 << 20

// affinity 闲置这么久就放掉它占的 slot
const sessionIdle = 2 * time.Minute

/**
 * session 是一个 affinity 绑定的 worker。
 */
type session struct {
	worker string
	// 正在转发的请求数
	active   int
	lastUsed time.Time
	released bool
}

type sessionKey struct {
	workload string
	affinity string
}

/**
 * dataPlane 实现 gRPC 的 Gateway 服务。
 */
type dataPlane struct {
	gleanerv1.UnimplementedGatewayServer
	g *Gateway
}

/**
 * serveData 在公网端口起 gRPC 入口, ctx 结束时停掉。
 */
func (g *Gateway) serveData(ctx context.Context, cert tls.Certificate) error {
	ln, err := net.Listen("tcp", g.cfg.PublicListen)
	if err != nil {
		return fmt.Errorf("gateway: listen %s: %w", g.cfg.PublicListen, err)
	}

	server := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(&tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		})),
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.MaxSendMsgSize(maxMessageBytes),
		grpc.UnaryInterceptor(g.authorize),
	)
	gleanerv1.RegisterGatewayServer(server, &dataPlane{g: g})

	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()

	log.Printf("[Info] gateway %s: client endpoint on %s", g.cfg.ID, g.cfg.PublicListen)
	err = server.Serve(ln)
	if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("gateway: client endpoint: %w", err)
	}
	return nil
}

/**
 * authorize 按 brain 下发的 key 列表校验 authorization 头。
 */
func (g *Gateway) authorize(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	if len(values) == 0 {
		return nil, status.Error(codes.Unauthenticated, "missing authorization")
	}
	key := strings.TrimPrefix(values[0], "Bearer ")
	sum := sha256.Sum256([]byte(key))

	g.mu.Lock()
	loaded := g.clientKeys != nil
	ok := g.clientKeys[hex.EncodeToString(sum[:])]
	g.mu.Unlock()

	if !loaded {
		return nil, status.Error(codes.Unavailable, "gateway has not reached the brain yet, client keys are unknown")
	}
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "unknown client key")
	}
	return handler(ctx, req)
}

func (d *dataPlane) Call(ctx context.Context, req *gleanerv1.CallRequest) (*gleanerv1.CallResponse, error) {
	if req.Workload == "" || req.Method == "" || !strings.HasPrefix(req.Path, "/") {
		return nil, status.Error(codes.InvalidArgument, "workload, method and a path starting with / are required")
	}
	g := d.g

	wk, done, err := g.acquire(ctx, req.Workload, req.Affinity, !relayed(ctx))
	if errors.Is(err, errRelay) {
		return g.relayCall(ctx, req)
	}
	if err != nil {
		return nil, err
	}

	start := time.Now()
	resp, err := g.forward(ctx, wk.addr, req)
	ms := float64(time.Since(start).Microseconds()) / 1000
	failed := err != nil || resp.Status >= 500
	out := 0
	if err == nil {
		out = proto.Size(resp)
	}
	done(ms, failed, int64(proto.Size(req)), int64(out))

	if err != nil {
		if ctx.Err() != nil {
			return nil, status.Errorf(codes.DeadlineExceeded, "worker %s did not answer in time", wk.id)
		}
		return nil, status.Errorf(codes.Unavailable, "worker %s: %v", wk.id, err)
	}
	resp.InstanceId = wk.id
	return resp, nil
}

func (d *dataPlane) Release(ctx context.Context, req *gleanerv1.ReleaseRequest) (*gleanerv1.ReleaseResponse, error) {
	g := d.g
	g.mu.Lock()
	k := sessionKey{req.Workload, req.Affinity}
	s, ok := g.sessions[k]
	if ok {
		s.released = true
		if s.active == 0 {
			g.dropSession(k, s)
		}
	}
	g.mu.Unlock()

	// 这台没有这个 affinity, 它多半是转给别的 gateway 时建的
	if !ok && !relayed(ctx) {
		return g.relayRelease(ctx, req)
	}
	return &gleanerv1.ReleaseResponse{}, nil
}

/**
 * picked 是挑中的 worker, 拷出来免得转发时还要持锁。
 */
type picked struct {
	id   string
	addr string
}

/**
 * acquire 给请求挑 worker: 有 affinity 的回到原来那台, 新的挑空 slot 最多的那台, 都满时等到 ctx 结束。
 * 这台一台 ready 的 worker 都没有、canRelay 且同地域别的 gateway 有这个服务的 ready worker 时返回 errRelay。
 * 返回的 done 必须调用, 记下这次请求并放掉占用。
 */
func (g *Gateway) acquire(ctx context.Context, workload, affinity string, canRelay bool) (picked, func(ms float64, failed bool, in, out int64), error) {
	k := sessionKey{workload, affinity}

	// 比客户端的 deadline 早一点放弃等 slot, 客户端才收得到 Busy, 知道请求没发出去
	wait := ctx
	deadline, ok := ctx.Deadline()
	if ok {
		margin := min(time.Second, time.Until(deadline)/10)
		var cancel context.CancelFunc
		wait, cancel = context.WithDeadline(ctx, deadline.Add(-margin))
		defer cancel()
	}

	for {
		g.mu.Lock()

		if affinity != "" {
			s, ok := g.sessions[k]
			if ok {
				wk := g.workers[s.worker]
				if wk == nil || (wk.report.State != wire.WorkerReady && wk.report.State != wire.WorkerDraining && wk.report.State != wire.WorkerUpdating) {
					g.dropSession(k, s)
					g.mu.Unlock()
					return picked{}, nil, status.Errorf(codes.FailedPrecondition, "worker %s that held affinity %s is gone", s.worker, affinity)
				}
				s.active++
				s.lastUsed = time.Now()
				g.mu.Unlock()
				return picked{wk.report.InstanceID, wk.report.Addr}, g.finish(workload, wk.report.InstanceID, k, s), nil
			}
		}

		wk, total := g.freeWorker(workload)
		// 换 gateway 时旧的这台 worker 走光了, 客户端还连着它, 请求经内网转给新的
		if wk == nil && total == 0 && canRelay && len(g.servingPeers(workload)) > 0 {
			g.mu.Unlock()
			return picked{}, nil, errRelay
		}
		if wk != nil {
			var s *session
			if affinity != "" {
				s = &session{worker: wk.report.InstanceID, active: 1, lastUsed: time.Now()}
				g.sessions[k] = s
				wk.sessions++
			} else {
				wk.loose++
			}
			g.updateInFlight(wk)
			g.mu.Unlock()
			return picked{wk.report.InstanceID, wk.report.Addr}, g.finish(workload, wk.report.InstanceID, k, s), nil
		}

		freed := g.freed
		g.mu.Unlock()

		select {
		case <-freed:
		case <-wait.Done():
			g.mu.Lock()
			g.rejected[workload]++
			g.mu.Unlock()

			if total == 0 {
				return picked{}, nil, status.Errorf(codes.Unavailable, "no ready worker for workload %s", workload)
			}
			return picked{}, nil, status.Errorf(codes.ResourceExhausted, "all %d slots of workload %s stayed busy", total, workload)
		}
	}
}

/**
 * freeWorker 找空 slot 最多的 ready worker, 同时返回这个服务 ready 的总 slot 数, 调用方要持有 mu。
 * 按空槽数不按占用比例: 空闲时先派给大机器, 槽少的小机器 (核也少, 一轮更慢) 只在大机器快满时才接活。
 */
func (g *Gateway) freeWorker(workload string) (*worker, int) {
	var best *worker
	total := 0
	for _, wk := range g.workers {
		if wk.report.Workload != workload || wk.report.State != wire.WorkerReady {
			continue
		}
		total += wk.report.Capacity

		free := wk.report.Capacity - wk.sessions - wk.loose
		if free <= 0 {
			continue
		}
		// 空槽多的是大机器或闲机器, 一样多时按实例 ID, 免得 map 顺序让结果随机
		bestFree := 0
		if best != nil {
			bestFree = best.report.Capacity - best.sessions - best.loose
		}
		if best == nil || free > bestFree || (free == bestFree && wk.report.InstanceID < best.report.InstanceID) {
			best = wk
		}
	}
	return best, total
}

/**
 * finish 返回请求结束时的收尾: 记统计, 放掉没有 affinity 的 slot。
 */
func (g *Gateway) finish(workload, instanceID string, k sessionKey, s *session) func(ms float64, failed bool, in, out int64) {
	return func(ms float64, failed bool, in, out int64) {
		g.mu.Lock()
		defer g.mu.Unlock()

		t := g.traffic[workload]
		t.Observe(ms, failed, in, out)
		g.traffic[workload] = t

		wk := g.workers[instanceID]
		if wk != nil {
			wk.traffic.Observe(ms, failed, in, out)
		}

		if s != nil {
			s.active--
			s.lastUsed = time.Now()
			if s.released && s.active == 0 {
				g.dropSession(k, s)
			}
			return
		}
		if wk != nil {
			wk.loose--
			g.updateInFlight(wk)
		}
		g.wake()
	}
}

/**
 * dropSession 删掉一个 affinity 并放掉它的 slot, 调用方要持有 mu。
 */
func (g *Gateway) dropSession(k sessionKey, s *session) {
	if g.sessions[k] != s {
		return
	}
	delete(g.sessions, k)

	wk := g.workers[s.worker]
	if wk != nil {
		wk.sessions--
		g.updateInFlight(wk)
	}
	g.wake()
}

/**
 * expireSessions 放掉闲置太久的 affinity, 调用方要持有 mu。
 */
func (g *Gateway) expireSessions(now time.Time) {
	for k, s := range g.sessions {
		if s.active == 0 && now.Sub(s.lastUsed) > sessionIdle {
			g.dropSession(k, s)
		}
	}
}

func (g *Gateway) updateInFlight(wk *worker) {
	wk.report.InFlight = wk.sessions + wk.loose
	wk.report.Sessions = wk.sessions
}

/**
 * wake 叫醒等 slot 的请求, 调用方要持有 mu。
 */
func (g *Gateway) wake() {
	close(g.freed)
	g.freed = make(chan struct{})
}

/**
 * forward 把请求原样转给 worker, 读完整个响应。
 */
func (g *Gateway) forward(ctx context.Context, addr string, req *gleanerv1.CallRequest) (*gleanerv1.CallResponse, error) {
	httpReq, err := http.NewRequestWithContext(ctx, req.Method, "http://"+addr+req.Path, bytes.NewReader(req.Body))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "bad request: %v", err)
	}
	for _, h := range req.Headers {
		if strings.EqualFold(h.Name, "Host") {
			httpReq.Host = h.Value
			continue
		}
		if hopByHop(h.Name) {
			continue
		}
		httpReq.Header.Add(h.Name, h.Value)
	}

	resp, err := g.upstream.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			log.Printf("[Warning] gateway: close response from %s: %v", addr, closeErr)
		}
	}()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMessageBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if len(body) > maxMessageBytes {
		return nil, fmt.Errorf("response is larger than %d bytes", maxMessageBytes)
	}

	out := &gleanerv1.CallResponse{Status: int32(resp.StatusCode), Body: body}
	for name, values := range resp.Header {
		if hopByHop(name) {
			continue
		}
		for _, v := range values {
			out.Headers = append(out.Headers, &gleanerv1.Header{Name: name, Value: v})
		}
	}
	return out, nil
}

func hopByHop(name string) bool {
	switch http.CanonicalHeaderKey(name) {
	case "Connection", "Keep-Alive", "Proxy-Connection", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length":
		return true
	}
	return false
}

/**
 * newUpstream 是转发给 worker 用的 client。
 */
func newUpstream() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// 不复用连接: 复用的连接断在半路时 net/http 会把 GET 自动重发一次, 有状态的服务不能收两次
	transport.DisableKeepAlives = true
	// 原样转发, 压缩由客户端和服务自己商量
	transport.DisableCompression = true
	transport.Proxy = nil
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
