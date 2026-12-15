package spot

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"
	"unicode/utf16"

	"golang.org/x/crypto/ssh"
)

/**
 * jobHost 是 job 在一种系统上的目录、脚本和远程命令: Linux 走 bash 和 systemd, Windows 走 PowerShell 和计划任务。
 */
type jobHost struct {
	windows bool
}

func hostFor(osName string) jobHost {
	return jobHost{windows: osName == "windows"}
}

// Windows 上放脚本、状态和日志的目录, 盘挂在 W:
const windowsJobDir = `W:\.gleaner`

func (h jobHost) dir() string {
	if h.windows {
		return windowsJobDir
	}
	return jobDir
}

func (h jobHost) path(file string) string {
	if h.windows {
		return windowsJobDir + `\` + file
	}
	return jobDir + "/" + file
}

/**
 * script 返回 run、checkpoint 这类脚本在这个系统上的文件名。
 */
func (h jobHost) script(name string) string {
	if h.windows {
		return name + ".ps1"
	}
	return name + ".sh"
}

/**
 * run 在 slot 上跑一段脚本: Linux 原样交给 bash, Windows 编码后交给 PowerShell, 免得引号被 sshd 和外层 PowerShell 各拆一遍。
 */
func (h jobHost) run(client *ssh.Client, script, stdin string) (string, error) {
	if !h.windows {
		return runRemote(client, script, stdin)
	}

	// 输出被重定向时进度条会变成一段 CLIXML 混进结果
	units := utf16.Encode([]rune("$ProgressPreference = 'SilentlyContinue'\n" + script))
	raw := make([]byte, 2*len(units))
	for i, unit := range units {
		binary.LittleEndian.PutUint16(raw[2*i:], unit)
	}
	return runRemote(client, "powershell.exe -NoProfile -NonInteractive -EncodedCommand "+base64.StdEncoding.EncodeToString(raw), stdin)
}

/**
 * writeFile 把内容写到 job 目录下的文件, 目录不存在就建。
 */
func (h jobHost) writeFile(client *ssh.Client, file, content string) error {
	if !h.windows {
		_, err := runRemote(client, "mkdir -p "+jobDir+" && cat > "+h.path(file), content)
		return err
	}

	data := []byte(content)
	// Windows PowerShell 5.1 把没有 BOM 的脚本当成系统代码页读, 中文会乱
	if strings.HasSuffix(file, ".ps1") && !strings.HasPrefix(content, "\uFEFF") {
		data = append([]byte("\uFEFF"), data...)
	}
	// 命令行最长 32767 个字符, 内容经过 base64 和 UTF-16 会胀大五倍多, 分段写
	const chunk = 4500
	for offset := 0; offset < len(data); offset += chunk {
		end := min(offset+chunk, len(data))
		mode := "Append"
		if offset == 0 {
			mode = "Create"
		}
		script := fmt.Sprintf(`$ErrorActionPreference = 'Stop'
New-Item -ItemType Directory -Force '%s' | Out-Null
$bytes = [Convert]::FromBase64String('%s')
$file = [IO.File]::Open('%s', '%s')
$file.Write($bytes, 0, $bytes.Length)
$file.Close()`, windowsJobDir, base64.StdEncoding.EncodeToString(data[offset:end]), h.path(file), mode)
		out, err := h.run(client, script, "")
		if err != nil {
			return fmt.Errorf("%w: %s", err, strings.TrimSpace(out))
		}
	}
	return nil
}

/**
 * hasScripts 检查盘上有没有上一次留下的 run 和 checkpoint 脚本。
 */
func (h jobHost) hasScripts(client *ssh.Client) bool {
	run, checkpoint := h.path(h.script("run")), h.path(h.script("checkpoint"))
	if h.windows {
		_, err := h.run(client, fmt.Sprintf(`if (-not ((Test-Path '%s') -and (Test-Path '%s'))) { exit 1 }`, run, checkpoint), "")
		return err == nil
	}
	_, err := runRemote(client, "test -f "+run+" -a -f "+checkpoint, "")
	return err == nil
}

/**
 * startWatchdog 写好看门狗, 清掉上一台留下的状态, 在后台起看门狗; ssh 断开后它照样跑。
 */
func (h jobHost) startWatchdog(client *ssh.Client) error {
	if !h.windows {
		err := h.writeFile(client, "watchdog.sh", watchdogScript)
		if err != nil {
			return fmt.Errorf("write watchdog.sh: %w", err)
		}
		// 上一台留下的状态要先删, 不然第一轮轮询会读到它
		out, err := runRemote(client, "cd "+jobDir+" && rm -f status checkpoint.request && systemd-run --unit=gleaner-job --collect --quiet bash "+jobDir+"/watchdog.sh", "")
		if err != nil {
			return fmt.Errorf("start watchdog: %w: %s", err, strings.TrimSpace(out))
		}
		return nil
	}

	err := h.writeFile(client, "watchdog.ps1", windowsWatchdogScript)
	if err != nil {
		return fmt.Errorf("write watchdog.ps1: %w", err)
	}
	// ssh 会话里起的进程会随会话一起被杀, 计划任务不会; 以 SYSTEM 跑, 相当于 Linux 上的 root
	out, err := h.run(client, fmt.Sprintf(`$ErrorActionPreference = 'Stop'
Remove-Item '%[1]s\status', '%[1]s\checkpoint.request' -ErrorAction SilentlyContinue
$action = New-ScheduledTaskAction -Execute powershell.exe -Argument '-NoProfile -NonInteractive -ExecutionPolicy Bypass -File %[1]s\watchdog.ps1'
$principal = New-ScheduledTaskPrincipal -UserId SYSTEM -LogonType ServiceAccount -RunLevel Highest
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName gleaner-job -Action $action -Principal $principal -Settings $settings -Force | Out-Null
Start-ScheduledTask -TaskName gleaner-job`, windowsJobDir), "")
	if err != nil {
		return fmt.Errorf("start watchdog: %w: %s", err, strings.TrimSpace(out))
	}
	return nil
}

/**
 * status 读看门狗写的状态, 以及看门狗还在不在跑。
 */
func (h jobHost) status(client *ssh.Client) (string, bool, error) {
	var out string
	var err error
	if h.windows {
		out, err = h.run(client, fmt.Sprintf(`$status = Get-Content '%s\status' -Raw -ErrorAction SilentlyContinue
$task = Get-ScheduledTask -TaskName gleaner-job -ErrorAction SilentlyContinue
"$status".Trim() + '|' + $task.State`, windowsJobDir), "")
	} else {
		out, err = runRemote(client, "printf '%s|' \"$(cat "+jobDir+"/status 2>/dev/null)\"; systemctl is-active gleaner-job", "")
		// is-active 不是 active 时退出码非 0, 有输出就算读到了
		if err != nil && strings.Contains(out, "|") {
			err = nil
		}
	}
	if err != nil {
		return "", false, err
	}

	status, state, _ := strings.Cut(strings.TrimSpace(out), "|")
	switch state {
	case "active", "activating", "Running", "Queued":
		return status, true, nil
	}
	return status, false, nil
}

/**
 * requestCheckpoint 让看门狗先跑 checkpoint 再停下 run。
 */
func (h jobHost) requestCheckpoint(client *ssh.Client, reason string) error {
	if h.windows {
		_, err := h.run(client, fmt.Sprintf(`Set-Content '%s\checkpoint.request' '%s'`, windowsJobDir, reason), "")
		return err
	}
	_, err := runRemote(client, "echo "+reason+" > "+jobDir+"/checkpoint.request", "")
	return err
}

/**
 * logTail 读 run.log 的最后 40 行。
 */
func (h jobHost) logTail(client *ssh.Client) (string, error) {
	if !h.windows {
		return runRemote(client, "tail -n 40 "+jobDir+"/run.log", "")
	}

	// run.log 是 UTF-8, 经过 PowerShell 和控制台代码页两道转换中文会乱, 所以按字节 base64 传回来
	out, err := h.run(client, fmt.Sprintf(`$file = [IO.File]::Open('%s\run.log', 'Open', 'Read', 'ReadWrite')
if ($file.Length -gt 65536) { [void]$file.Seek(-65536, 'End') }
$reader = New-Object IO.StreamReader($file, [Text.Encoding]::UTF8)
$lines = $reader.ReadToEnd() -split "`+"`r?`n"+`"
$reader.Close()
[Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes((($lines | Select-Object -Last 40) -join "`+"`n"+`")))`, windowsJobDir), "")
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(out))
	}
	text, err := base64.StdEncoding.DecodeString(strings.TrimSpace(out))
	if err != nil {
		return "", err
	}
	return string(text), nil
}

// Windows 的看门狗, 由计划任务以 SYSTEM 跑, 约定和 Linux 的一样: 状态写在 status, 收尾请求读 checkpoint.request。
// run.ps1 的退出码要靠 -File 才准; chcp 65001 让 run.log 里的中文是 UTF-8。
// 没有 SIGINT 可发, checkpoint.ps1 自己负责让 run.ps1 手上的活停在能续的地方, 之后整棵进程树直接杀掉。
const windowsWatchdogScript = `$dir = 'W:\.gleaner'
Set-Location W:\
Add-Content "$dir\run.log" ("` + "`r`n" + `== {0} {1}" -f $env:COMPUTERNAME, (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'))
Set-Content "$dir\status" ('running {0}' -f [DateTimeOffset]::UtcNow.ToUnixTimeSeconds())
$run = Start-Process cmd.exe -ArgumentList "/c chcp 65001 >NUL & powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $dir\run.ps1 >> $dir\run.log 2>&1 < NUL" -WorkingDirectory W:\ -WindowStyle Hidden -PassThru
# 不先取一次 Handle, 进程退出后 ExitCode 是空的
$null = $run.Handle

$reason = ''
while (-not $run.HasExited) {
  try {
    $token = (Invoke-WebRequest -UseBasicParsing -Method Put -Uri http://100.100.100.200/latest/api/token -Headers @{ 'X-aliyun-ecs-metadata-token-ttl-seconds' = '60' } -TimeoutSec 2).Content
    $null = Invoke-WebRequest -UseBasicParsing -Uri http://100.100.100.200/latest/meta-data/instance/spot/termination-time -Headers @{ 'X-aliyun-ecs-metadata-token' = $token } -TimeoutSec 2
    $reason = 'reclaim'
    break
  } catch {
    # 没有回收通知时这个地址是 404
  }
  if (Test-Path "$dir\checkpoint.request") {
    $reason = (Get-Content "$dir\checkpoint.request" -Raw).Trim()
    break
  }
  Start-Sleep -Seconds 2
}

if (-not $reason) {
  $run.WaitForExit()
  $code = $run.ExitCode
  Write-VolumeCache -DriveLetter W
  Set-Content "$dir\status" "exited $code"
  Write-VolumeCache -DriveLetter W
  exit 0
}

Set-Content "$dir\status" "checkpointing $reason"
$start = Get-Date
Add-Content "$dir\checkpoint.log" ("` + "`r`n" + `== {0} checkpoint for {1} {2}" -f $env:COMPUTERNAME, $reason, (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'))
$checkpoint = Start-Process cmd.exe -ArgumentList "/c chcp 65001 >NUL & powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $dir\checkpoint.ps1 >> $dir\checkpoint.log 2>&1 < NUL" -WorkingDirectory W:\ -WindowStyle Hidden -PassThru
$null = $checkpoint.Handle
if ($checkpoint.WaitForExit(170000)) {
  $code = $checkpoint.ExitCode
} else {
  taskkill.exe /T /F /PID $checkpoint.Id | Out-Null
  $code = 124
}
taskkill.exe /T /F /PID $run.Id | Out-Null
Write-VolumeCache -DriveLetter W
Set-Content "$dir\status" ('checkpointed {0} {1} {2}' -f $code, $reason, [int]((Get-Date) - $start).TotalSeconds)
Write-VolumeCache -DriveLetter W
`
