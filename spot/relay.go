package spot

import (
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"time"
)

/**
 * relay 处理 CONNECT <slot 名>:<端口>, 从 gleaner 直连那台 slot 的公网 IP, 再双向转发。
 */
func (s *Service) relay(w http.ResponseWriter, r *http.Request) {
	name, port, err := net.SplitHostPort(r.Host)
	if err != nil {
		http.Error(w, "CONNECT target must be <slot name>:<port>", http.StatusBadRequest)
		return
	}

	slot, err := s.find(r.Context(), name)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if slot.PublicIP == "" {
		http.Error(w, "slot "+name+" has no public ip yet", http.StatusConflict)
		return
	}

	addr := net.JoinHostPort(slot.PublicIP, port)
	upstream, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		closeConn(upstream, addr)
		http.Error(w, "connection cannot be hijacked", http.StatusInternalServerError)
		return
	}
	client, buffered, err := hijacker.Hijack()
	if err != nil {
		closeConn(upstream, addr)
		log.Printf("[Error] relay %s: hijack: %v", name, err)
		return
	}

	_, err = client.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n"))
	if err != nil {
		closeConn(upstream, addr)
		closeConn(client, "relay client")
		return
	}

	started := time.Now()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		// 客户端可能在 CONNECT 头后面紧跟着发了数据, 已经读进 buffered 里
		_, copyErr := io.Copy(upstream, buffered)
		logCopyErr(name, "to slot", copyErr)
		closeWrite(upstream)
	}()
	go func() {
		defer wg.Done()
		_, copyErr := io.Copy(client, upstream)
		logCopyErr(name, "from slot", copyErr)
		closeWrite(client)
	}()
	wg.Wait()

	closeConn(upstream, addr)
	closeConn(client, "relay client")
	log.Printf("[Info] relay %s:%s closed after %s", name, port, time.Since(started).Round(time.Second))
}

func closeWrite(conn net.Conn) {
	half, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		return
	}
	// 对端先断开时这里必然报 not connected, 连接马上就整个关掉, 不用记
	_ = half.CloseWrite()
}

func closeConn(conn io.Closer, what string) {
	err := conn.Close()
	if err != nil {
		log.Printf("[Warning] close %s: %v", what, err)
	}
}

func logCopyErr(name, direction string, err error) {
	if err != nil {
		log.Printf("[Warning] relay %s %s: %v", name, direction, err)
	}
}
