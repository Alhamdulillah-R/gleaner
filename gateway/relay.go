package gateway

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"math/rand/v2"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Alhamdulillah-R/gleaner/certs"
	"github.com/Alhamdulillah-R/gleaner/gen/gleanerv1"
	"github.com/Alhamdulillah-R/gleaner/wire"
)

// 转过一次的请求带着它, 收到的 gateway 不再往外转, 免得两台都没 worker 时来回转
const relayHeader = "x-gleaner-relayed-by"

// errRelay 表示本地一台 ready 的 worker 都没有, 该转给同地域别的 gateway
var errRelay = errors.New("gateway: no ready worker here")

/**
 * peerConn 是到同地域另一台 gateway 数据面的连接。
 */
type peerConn struct {
	peer   wire.GatewayPeer
	conn   *grpc.ClientConn
	client gleanerv1.GatewayClient
}

/**
 * setPeers 换上 brain 给的同地域 gateway 列表, 关掉不再需要的连接, 调用方要持有 mu。
 * 地址和证书没变的沿用原来的连接, 只换它有 ready worker 的服务。
 */
func (g *Gateway) setPeers(peers []wire.GatewayPeer) {
	next := map[string]*peerConn{}
	for _, p := range peers {
		old, ok := g.peers[p.ID]
		if ok && old.peer.Addr == p.Addr && old.peer.CertSHA256 == p.CertSHA256 {
			old.peer = p
			next[p.ID] = old
			continue
		}

		conn, err := dialPeer(p)
		if err != nil {
			log.Printf("[Warning] gateway: dial peer %s at %s: %v", p.ID, p.Addr, err)
			continue
		}
		next[p.ID] = &peerConn{peer: p, conn: conn, client: gleanerv1.NewGatewayClient(conn)}
	}

	for id, old := range g.peers {
		if next[id] == old {
			continue
		}
		err := old.conn.Close()
		if err != nil {
			log.Printf("[Warning] gateway: close peer %s: %v", id, err)
		}
	}
	g.peers = next
	// 等 worker 的请求重新看一眼, 别的 gateway 可能刚有了能转的 worker
	g.wake()
}

/**
 * dialPeer 连另一台 gateway 的数据面, 按 brain 给的指纹校验它的自签证书。
 */
func dialPeer(p wire.GatewayPeer) (*grpc.ClientConn, error) {
	creds := credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: certs.GatewayName,
		// 证书链不校验, 由 VerifyPeerCertificate 按指纹校验
		InsecureSkipVerify: true,
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return errors.New("peer sent no certificate")
			}
			got := certs.Fingerprint(rawCerts[0])
			if got != p.CertSHA256 {
				return fmt.Errorf("peer certificate %s does not match the pinned %s", got, p.CertSHA256)
			}
			return nil
		},
	})
	return grpc.NewClient(p.Addr,
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageBytes), grpc.MaxCallSendMsgSize(maxMessageBytes)),
	)
}

/**
 * relayed 判断请求是不是别的 gateway 转来的。
 */
func relayed(ctx context.Context) bool {
	md, _ := metadata.FromIncomingContext(ctx)
	return len(md.Get(relayHeader)) > 0
}

/**
 * servingPeers 按 ID 排好列出有这个服务 ready worker 的 peer, 调用方要持有 mu。
 */
func (g *Gateway) servingPeers(workload string) []string {
	var ids []string
	for id, p := range g.peers {
		if slices.Contains(p.peer.Workloads, workload) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

/**
 * pickPeer 在有这个服务 ready worker 的 gateway 里挑一台转发: 有 affinity 的按它哈希, 同一个 affinity 总落到同一台; 没有就随机。
 */
func (g *Gateway) pickPeer(workload, affinity string) *peerConn {
	g.mu.Lock()
	defer g.mu.Unlock()

	ids := g.servingPeers(workload)
	if len(ids) == 0 {
		return nil
	}

	i := rand.IntN(len(ids))
	if affinity != "" {
		h := fnv.New32a()
		h.Write([]byte(affinity))
		i = int(h.Sum32() % uint32(len(ids)))
	}
	return g.peers[ids[i]]
}

/**
 * outgoing 把客户端的 key 原样带给对方, 再标上是从这台转过去的。
 */
func (g *Gateway) outgoing(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	out := metadata.Pairs(relayHeader, g.cfg.ID)
	for _, v := range md.Get("authorization") {
		out.Append("authorization", v)
	}
	return metadata.NewOutgoingContext(ctx, out)
}

/**
 * relayCall 把请求转给同地域另一台 gateway, 流量也记在这台的统计里, 它同样占这台的带宽。
 */
func (g *Gateway) relayCall(ctx context.Context, req *gleanerv1.CallRequest) (*gleanerv1.CallResponse, error) {
	p := g.pickPeer(req.Workload, req.Affinity)
	if p == nil {
		return nil, status.Errorf(codes.Unavailable, "no ready worker for workload %s", req.Workload)
	}

	start := time.Now()
	resp, err := p.client.Call(g.outgoing(ctx), req)
	ms := float64(time.Since(start).Microseconds()) / 1000

	out := 0
	if err == nil {
		out = proto.Size(resp)
	}
	failed := err != nil || resp.Status >= 500

	g.mu.Lock()
	t := g.traffic[req.Workload]
	t.Observe(ms, failed, int64(proto.Size(req)), int64(out))
	g.traffic[req.Workload] = t
	g.mu.Unlock()

	if err != nil {
		st, ok := status.FromError(err)
		if ok {
			return nil, status.Errorf(st.Code(), "via gateway %s: %s", p.peer.ID, st.Message())
		}
		return nil, status.Errorf(codes.Unavailable, "via gateway %s: %v", p.peer.ID, err)
	}
	return resp, nil
}

/**
 * relayRelease 把 affinity 的释放转给转发 Call 时挑的那台。
 */
func (g *Gateway) relayRelease(ctx context.Context, req *gleanerv1.ReleaseRequest) (*gleanerv1.ReleaseResponse, error) {
	p := g.pickPeer(req.Workload, req.Affinity)
	if p == nil {
		return &gleanerv1.ReleaseResponse{}, nil
	}
	return p.client.Release(g.outgoing(ctx), req)
}
