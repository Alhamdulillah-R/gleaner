package spot

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"
)

/**
 * sshKey 从 token 派生 gleaner 自己登录 slot 的密钥, 重启后不变, 不用另外保管。
 */
func sshKey(token string) (ssh.Signer, string, error) {
	seed := sha256.Sum256([]byte("gleaner slot ssh key\n" + token))
	signer, err := ssh.NewSignerFromKey(ed25519.NewKeyFromSeed(seed[:]))
	if err != nil {
		return nil, "", err
	}

	public := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(signer.PublicKey()))) + " gleaner"
	return signer, public, nil
}

/**
 * dialSlot 用 gleaner 的密钥登录 slot, Linux 是 root, Windows 是 Administrator。
 */
func (s *Service) dialSlot(slot SlotView) (*ssh.Client, error) {
	addr := net.JoinHostPort(slot.PublicIP, strconv.Itoa(sshPort))
	conn, err := net.DialTimeout("tcp", addr, 15*time.Second)
	if err != nil {
		return nil, err
	}

	// ClientConfig.Timeout 只管 TCP 建连; 机器卡死时内核照样接 TCP, sshd 却不发 banner, 握手会一直挂着
	err = conn.SetDeadline(time.Now().Add(30 * time.Second))
	if err != nil {
		closeConn(conn, "ssh to "+addr)
		return nil, err
	}
	sshConn, chans, reqs, err := ssh.NewClientConn(conn, addr, &ssh.ClientConfig{
		User: slot.SSHUser,
		Auth: []ssh.AuthMethod{ssh.PublicKeys(s.signer)},
		// slot 都是临时机器, 每台的主机密钥都不一样, 没有可比对的
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
	})
	// 握手失败时 NewClientConn 已经关了 conn
	if err != nil {
		return nil, err
	}
	err = conn.SetDeadline(time.Time{})
	if err != nil {
		closeConn(sshConn, "ssh to "+addr)
		return nil, err
	}
	return ssh.NewClient(sshConn, chans, reqs), nil
}

/**
 * runRemote 在 slot 上跑一条命令, stdin 非空时喂给它, 返回合并的输出; 30 秒没跑完就断开整个连接。
 */
func runRemote(client *ssh.Client, command, stdin string) (string, error) {
	// 机器没了时对面不回 RST, 开会话也会一直挂着, 所以计时要从开会话算起, 超时关整个连接
	timer := time.AfterFunc(30*time.Second, func() {
		// 只为打断下面的调用, 超时体现在它们的返回值里
		_ = client.Close()
	})
	defer timer.Stop()

	session, err := client.NewSession()
	if err != nil {
		return "", err
	}
	defer func() {
		// Run 结束时会话已经关了, 再关一次报 EOF
		closeErr := session.Close()
		if closeErr != nil && !errors.Is(closeErr, io.EOF) {
			log.Printf("[Warning] close ssh session: %v", closeErr)
		}
	}()

	if stdin != "" {
		session.Stdin = strings.NewReader(stdin)
	}
	out, err := session.CombinedOutput(command)
	return string(out), err
}
