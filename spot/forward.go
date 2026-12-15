package spot

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

/**
 * Forward 在本地 listen 上收连接, 每条都经 gleaner 的 CONNECT 中转到 target (<slot 名>:<端口>), 给 mstsc 这类不会走代理的客户端用。
 */
func Forward(ctx context.Context, server, token, listen, target string) error {
	u, err := url.Parse(server)
	if err != nil || u.Host == "" {
		return fmt.Errorf("forward: server must look like http://host:port, got %q", server)
	}
	_, _, err = net.SplitHostPort(target)
	if err != nil {
		return fmt.Errorf("forward: target must be <slot name>:<port>: %w", err)
	}

	// 先试一条, token 或名字不对时直接报错退出
	probe, err := dialRelay(u.Host, token, target)
	if err != nil {
		return err
	}
	closeConn(probe, "probe")

	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return fmt.Errorf("forward: listen %s: %w", listen, err)
	}
	log.Printf("[Info] forwarding %s -> %s via %s", ln.Addr(), target, u.Host)

	go func() {
		<-ctx.Done()
		closeConn(ln, "listener")
	}()

	for {
		local, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("forward: accept: %w", err)
		}
		go forwardOne(local, u.Host, token, target)
	}
}

func forwardOne(local net.Conn, server, token, target string) {
	remote, err := dialRelay(server, token, target)
	if err != nil {
		log.Printf("[Error] %v", err)
		closeConn(local, "local")
		return
	}
	log.Printf("[Info] %s connected", local.RemoteAddr())

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, copyErr := io.Copy(remote, local)
		logCopyErr(target, "to slot", copyErr)
		closeWrite(remote)
	}()
	go func() {
		defer wg.Done()
		_, copyErr := io.Copy(local, remote)
		logCopyErr(target, "from slot", copyErr)
		closeWrite(local)
	}()
	wg.Wait()

	closeConn(remote, "relay")
	closeConn(local, "local")
	log.Printf("[Info] %s closed", local.RemoteAddr())
}

/**
 * dialRelay 连 gleaner 发 CONNECT, 返回打通到 slot 的连接。
 */
func dialRelay(server, token, target string) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", server, 15*time.Second)
	if err != nil {
		return nil, fmt.Errorf("forward: dial gleaner %s: %w", server, err)
	}

	_, err = fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Bearer %s\r\n\r\n", target, target, token)
	if err != nil {
		closeConn(conn, "relay")
		return nil, fmt.Errorf("forward: send CONNECT: %w", err)
	}

	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodConnect})
	if err != nil {
		closeConn(conn, "relay")
		return nil, fmt.Errorf("forward: read CONNECT response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		closeConn(conn, "relay")
		return nil, fmt.Errorf("forward: gleaner refused %s: %s %s", target, resp.Status, strings.TrimSpace(string(body)))
	}
	// sshd 这类服务端先说话, 它的头几个字节可能已经和响应头一起读进 reader
	return &bufferedConn{Conn: conn, reader: reader}, nil
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func (c *bufferedConn) CloseWrite() error {
	tcp, ok := c.Conn.(*net.TCPConn)
	if !ok {
		return errors.New("not a tcp connection")
	}
	return tcp.CloseWrite()
}
