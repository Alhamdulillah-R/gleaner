package spot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

/**
 * postBoard 往敲敲发一帖, tag 是收信会话的 namespace。
 */
func (s *Service) postBoard(ctx context.Context, tag, summary, body string) error {
	board := s.cfg.Board
	payload, err := json.Marshal(map[string]any{
		"method": "board_post",
		"params": map[string]any{
			"tags":    []string{tag},
			"summary": summary,
			"body":    body,
			"author":  "gleaner",
		},
		"caller": map[string]string{
			"installation_code": board.InstallationCode,
			"device_code":       board.DeviceCode,
		},
	})
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, board.URL+"/v1/rpc", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+board.Token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("board_post: %w", err)
	}
	defer closeConn(resp.Body, "board response")

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("board_post: read response: %w", err)
	}
	result := struct {
		Error *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}{}
	err = json.Unmarshal(raw, &result)
	if err != nil {
		return fmt.Errorf("board_post: HTTP %d: %s", resp.StatusCode, raw)
	}
	if result.Error != nil {
		return fmt.Errorf("board_post: %s: %s", result.Error.Code, result.Error.Message)
	}
	return nil
}
