// cpuhash 是一个吃 CPU 的示例服务: POST /work 做若干轮 SHA-256, GET /healthz 报健康。
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		log.Fatal("[Error] cpuhash: PORT is not set")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, err := w.Write([]byte("ok\n"))
		if err != nil {
			log.Printf("[Warning] cpuhash: write health: %v", err)
		}
	})
	mux.HandleFunc("POST /work", func(w http.ResponseWriter, r *http.Request) {
		rounds := 1_000_000
		if v := r.URL.Query().Get("rounds"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > 100_000_000 {
				http.Error(w, "rounds must be between 1 and 100000000", http.StatusBadRequest)
				return
			}
			rounds = n
		}

		start := time.Now()
		sum := sha256.Sum256([]byte(r.URL.RawQuery))
		for range rounds - 1 {
			sum = sha256.Sum256(sum[:])
		}

		_, err := fmt.Fprintf(w, "%s %d %s\n", hex.EncodeToString(sum[:]), rounds, time.Since(start))
		if err != nil {
			log.Printf("[Warning] cpuhash: write result: %v", err)
		}
	})

	log.Printf("[Info] cpuhash: listening on :%s", port)
	server := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Fatal(server.ListenAndServe())
}
