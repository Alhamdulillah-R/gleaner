package spot

import (
	"context"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"
)

/**
 * tunnel 是 gleaner 到一台 slot 的常驻 ssh 连接, 把 slot 上 127.0.0.1 的端口反向接到登记过的服务。
 */
type tunnel struct {
	client   *ssh.Client
	services map[string]int
}

/**
 * servicesTagValue 校验要的服务都登记过, 拼成 slot 上的 tag 值 name=port,...。
 */
func (s *Service) servicesTagValue(names []string) (string, error) {
	var entries []string
	sorted := slices.Sorted(slices.Values(names))
	for _, name := range slices.Compact(sorted) {
		svc, ok := s.cfg.Services[name]
		if !ok {
			return "", fmt.Errorf("service %q is not configured, configured: %v", name, slices.Sorted(maps.Keys(s.cfg.Services)))
		}
		entries = append(entries, name+"="+strconv.Itoa(svc.SlotPort))
	}

	value := strings.Join(entries, ",")
	if len(value) > 128 {
		return "", fmt.Errorf("too many services for one slot: %s", value)
	}
	return value, nil
}

/**
 * parseServices 把 tag 值 name=port,... 还原成服务名到端口。
 */
func parseServices(value string) map[string]int {
	if value == "" {
		return nil
	}

	services := map[string]int{}
	for _, entry := range strings.Split(value, ",") {
		name, port, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		// tag 是 launch 自己写的, 解析不了就跳过
		n, err := strconv.Atoi(port)
		if err != nil {
			continue
		}
		services[name] = n
	}
	return services
}

/**
 * openTunnel 登录 slot, 在它的 127.0.0.1 上监听要的服务端口, 连进来的转给集群这边的服务; replace 时先断掉已有的连接。
 */
func (s *Service) openTunnel(slot SlotView, replace bool) error {
	s.tunnelMu.Lock()
	defer s.tunnelMu.Unlock()

	s.mu.Lock()
	old := s.tunnels[slot.Name]
	s.mu.Unlock()
	if old != nil && !replace {
		return nil
	}
	if old != nil {
		s.closeTunnel(slot.Name)
	}

	client, err := s.dialSlot(slot)
	if err != nil {
		return fmt.Errorf("ssh: %w", err)
	}

	for name, port := range slot.Services {
		svc, ok := s.cfg.Services[name]
		if !ok {
			log.Printf("[Warning] slot %s wants service %s, which is no longer configured", slot.Name, name)
			continue
		}

		listener, err := client.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			closeConn(client, "tunnel to "+slot.Name)
			return fmt.Errorf("listen on 127.0.0.1:%d of %s for %s: %w", port, slot.Name, name, err)
		}
		go serveTunnel(slot.Name, name, listener, svc.Target)
	}

	t := &tunnel{client: client, services: slot.Services}
	s.mu.Lock()
	s.tunnels[slot.Name] = t
	s.mu.Unlock()
	log.Printf("[Info] tunnel to %s up for %v", slot.Name, slices.Sorted(maps.Keys(slot.Services)))

	go s.keepTunnel(slot.Name, t)
	return nil
}

/**
 * closeTunnel 断开到 slot 的反向连接, slot 上的监听随之关掉。
 */
func (s *Service) closeTunnel(name string) {
	s.mu.Lock()
	t := s.tunnels[name]
	delete(s.tunnels, name)
	s.mu.Unlock()

	if t != nil {
		closeConn(t.client, "tunnel to "+name)
	}
}

/**
 * keepTunnel 定时发心跳, 连接断了就把它从表里拿掉, 由 RunTunnels 重连。
 */
func (s *Service) keepTunnel(name string, t *tunnel) {
	done := make(chan struct{})
	go func() {
		// 只等连接结束, 断开原因不重要
		_ = t.client.Wait()
		close(done)
	}()

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			s.mu.Lock()
			if s.tunnels[name] == t {
				delete(s.tunnels, name)
			}
			s.mu.Unlock()
			log.Printf("[Info] tunnel to %s closed", name)
			return

		case <-ticker.C:
			// 机器没了时对面不回 RST, 不发心跳发现不了
			timer := time.AfterFunc(15*time.Second, func() {
				_ = t.client.Close()
			})
			_, _, err := t.client.SendRequest("keepalive@openssh.com", true, nil)
			timer.Stop()
			if err != nil {
				_ = t.client.Close()
			}
		}
	}
}

/**
 * serveTunnel 接 slot 上监听端口进来的连接, 每条都转到 target; ssh 连接断了 Accept 就返回错误。
 */
func serveTunnel(slot, service string, listener net.Listener, target string) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		go pipeService(slot, service, conn, target)
	}
}

/**
 * pipeService 把 slot 上进来的一条连接和集群这边的服务双向对接。
 */
func pipeService(slot, service string, conn net.Conn, target string) {
	upstream, err := net.DialTimeout("tcp", target, 10*time.Second)
	if err != nil {
		log.Printf("[Warning] tunnel %s: service %s at %s: %v", slot, service, target, err)
		closeConn(conn, "tunnel connection from "+slot)
		return
	}

	name := slot + "/" + service
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, copyErr := io.Copy(upstream, conn)
		logCopyErr(name, "to service", copyErr)
		closeWrite(upstream)
	}()
	go func() {
		defer wg.Done()
		_, copyErr := io.Copy(conn, upstream)
		logCopyErr(name, "from service", copyErr)
		closeWrite(conn)
	}()
	wg.Wait()

	closeConn(upstream, target)
	closeConn(conn, "tunnel connection from "+slot)
}

/**
 * RunTunnels 每 20 秒对一遍: 要服务的 slot 没连上的去连 (gleaner 重启、连接断了), 机器没了的断开。
 */
func (s *Service) RunTunnels(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		slots, err := s.List(ctx)
		if err != nil {
			log.Printf("[Warning] tunnels: list slots: %v", err)
			continue
		}

		alive := map[string]bool{}
		for _, slot := range slots {
			if len(slot.Services) == 0 || slot.Status != "Running" || slot.PublicIP == "" {
				continue
			}
			alive[slot.Name] = true

			s.mu.Lock()
			_, ok := s.tunnels[slot.Name]
			s.mu.Unlock()
			// 还在开机的 sshd 没切到 443, 等 Create 自己接
			if ok || !sshAnswers(net.JoinHostPort(slot.PublicIP, strconv.Itoa(sshPort))) {
				continue
			}

			err = s.openTunnel(slot, false)
			if err != nil {
				log.Printf("[Warning] tunnel to %s: %v", slot.Name, err)
			}
		}

		s.mu.Lock()
		var gone []string
		for name := range s.tunnels {
			if !alive[name] {
				gone = append(gone, name)
			}
		}
		s.mu.Unlock()
		for _, name := range gone {
			s.closeTunnel(name)
		}
	}
}

/**
 * AddServices 给活着的 slot 再接通几个服务, 已有的保留。
 */
func (s *Service) AddServices(ctx context.Context, name string, services []string) (SlotView, error) {
	found, err := s.find(ctx, name)
	if err != nil {
		return SlotView{}, err
	}
	slot := toView(found)

	names := slices.Collect(maps.Keys(slot.Services))
	value, err := s.servicesTagValue(append(names, services...))
	if err != nil {
		return SlotView{}, err
	}

	err = s.cloud.TagInstance(ctx, found.Region, found.ID, map[string]string{servicesTag: value})
	if err != nil {
		return SlotView{}, err
	}
	slot.Services = parseServices(value)

	err = s.openTunnel(slot, true)
	if err != nil {
		return SlotView{}, err
	}
	return slot, nil
}
