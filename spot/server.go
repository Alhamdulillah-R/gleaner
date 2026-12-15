package spot

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type quoteInput struct {
	Region       string  `json:"region,omitempty" jsonschema:"region id, default is the first enabled region (ap-northeast-1 Tokyo)"`
	CPU          int     `json:"cpu,omitempty" jsonschema:"minimum vCPU count"`
	MemoryGiB    float64 `json:"memory_gib,omitempty" jsonschema:"minimum memory in GiB; types under 1 GiB are skipped unless instance_type names one"`
	Arch         string  `json:"arch,omitempty" jsonschema:"amd64 (default) or arm64"`
	InstanceType string  `json:"instance_type,omitempty" jsonschema:"exact instance type, e.g. ecs.c7.2xlarge"`
	Zone         string  `json:"zone,omitempty" jsonschema:"zone id, e.g. ap-northeast-1c; use it to avoid a zone whose spot capacity keeps getting reclaimed"`
	Volume       bool    `json:"volume,omitempty" jsonschema:"only offerings that can attach a persistent volume"`
	OS           string  `json:"os,omitempty" jsonschema:"linux (default) or windows; windows prices include the license"`
	GPU          bool    `json:"gpu,omitempty" jsonschema:"only types with a GPU, e.g. the cheap vGPU slices ecs.sgn7i-vws-* in ap-northeast-1c"`
	Protect      *bool   `json:"protect,omitempty" jsonschema:"price with the 1 hour protection during which the cloud does not reclaim the slot, about 11-18% dearer; default true"`
}

/**
 * protected 把没传的 protect 当成 true。
 */
func protected(protect *bool) bool {
	return protect == nil || *protect
}

func (in quoteInput) request() QuoteRequest {
	return QuoteRequest{
		Region:       in.Region,
		CPU:          in.CPU,
		MemoryGiB:    in.MemoryGiB,
		Arch:         in.Arch,
		InstanceType: in.InstanceType,
		Zone:         in.Zone,
		Volume:       in.Volume,
		OS:           in.OS,
		GPU:          in.GPU,
		Protect:      protected(in.Protect),
	}
}

type newSlotInput struct {
	Region       string  `json:"region,omitempty" jsonschema:"region id, default is the first enabled region (ap-northeast-1 Tokyo). Mainland China regions reach GitHub, npm and Google Maven slowly"`
	CPU          int     `json:"cpu,omitempty" jsonschema:"minimum vCPU count"`
	MemoryGiB    float64 `json:"memory_gib,omitempty" jsonschema:"minimum memory in GiB; types under 1 GiB are skipped unless instance_type names one"`
	Arch         string  `json:"arch,omitempty" jsonschema:"amd64 (default) or arm64"`
	InstanceType string  `json:"instance_type,omitempty" jsonschema:"exact instance type, e.g. ecs.c7.2xlarge"`
	Zone         string  `json:"zone,omitempty" jsonschema:"zone id, e.g. ap-northeast-1c; use it to avoid a zone whose spot capacity keeps getting reclaimed"`
	TTLMinutes   int     `json:"ttl_minutes,omitempty" jsonschema:"minutes until the slot is released automatically, at least 60, default from config"`
	Volume       string  `json:"volume,omitempty" jsonschema:"persistent volume name mounted at /work; created if missing, restored if hibernated"`
	VolumeGiB    int     `json:"volume_gib,omitempty" jsonschema:"size of the volume when it has to be created, at least 20"`
	SSHPublicKey string  `json:"ssh_public_key,omitempty" jsonschema:"extra public key for root besides the configured ones"`
	Owner        string  `json:"owner,omitempty" jsonschema:"who opens the slot, only recorded as a tag"`
	OS           string  `json:"os,omitempty" jsonschema:"linux (default) or windows (Server 2022 with desktop; remote desktop as Administrator with the returned password through CONNECT <name>:3389, about 5 minutes to boot, 7-8 with a GPU)"`
	GPU          bool    `json:"gpu,omitempty" jsonschema:"only types with a GPU; on windows the GRID driver is installed before the slot is returned"`
	Protect      *bool   `json:"protect,omitempty" jsonschema:"1 hour protection after launch during which the cloud does not reclaim the slot (see protected_until), about 11-18% dearer; default true"`
}

func (in newSlotInput) request() CreateRequest {
	req := CreateRequest{
		QuoteRequest: QuoteRequest{
			Region:       in.Region,
			CPU:          in.CPU,
			MemoryGiB:    in.MemoryGiB,
			Arch:         in.Arch,
			InstanceType: in.InstanceType,
			Zone:         in.Zone,
			OS:           in.OS,
			GPU:          in.GPU,
			Protect:      protected(in.Protect),
		},
		TTLMinutes: in.TTLMinutes,
		Volume:     in.Volume,
		VolumeGiB:  in.VolumeGiB,
		Owner:      in.Owner,
	}
	if in.SSHPublicKey != "" {
		req.SSHKeys = []string{in.SSHPublicKey}
	}
	return req
}

type nameInput struct {
	Name string `json:"name" jsonschema:"slot or volume name"`
}

type moveInput struct {
	Name   string `json:"name" jsonschema:"volume name"`
	Region string `json:"region" jsonschema:"destination region id"`
}

type extendInput struct {
	Name       string `json:"name" jsonschema:"slot name"`
	TTLMinutes int    `json:"ttl_minutes" jsonschema:"new lifetime counted from now, in minutes, at least 60"`
}

type quotesOutput struct {
	Quotes []Quote `json:"quotes"`
}

type slotsOutput struct {
	Slots []SlotView `json:"slots"`
}

type volumesOutput struct {
	Volumes []VolumeView `json:"volumes"`
}

type doneOutput struct {
	Done string `json:"done"`
}

/**
 * Run 起 HTTP 服务 (MCP 在 /mcp, REST 在 /v1, CONNECT 转发到 slot) 和后台冬眠检查, ctx 结束时退出。
 */
func (s *Service) Run(ctx context.Context) error {
	server := mcp.NewServer(&mcp.Implementation{Name: "gleaner", Version: "1"}, nil)
	s.addTools(server)

	mux := http.NewServeMux()
	mux.Handle("/mcp", s.auth(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return server
	}, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})))
	s.addRoutes(mux)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	relay := s.auth(http.HandlerFunc(s.relay))
	srv := &http.Server{
		Addr: s.cfg.Listen,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodConnect {
				relay.ServeHTTP(w, r)
				return
			}
			mux.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go s.RunHibernator(ctx)

	errc := make(chan error, 1)
	go func() {
		log.Printf("[Info] spot listening on %s, regions %v", s.cfg.Listen, s.cfg.Regions)
		errc <- srv.ListenAndServe()
	}()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := srv.Shutdown(shutdownCtx)
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

/**
 * auth 校验 bearer token, CONNECT 客户端一般放在 Proxy-Authorization 里。
 */
func (s *Service) auth(next http.Handler) http.Handler {
	want := []byte("Bearer " + s.cfg.Token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("Authorization")
		if got == "" {
			got = r.Header.Get("Proxy-Authorization")
		}
		if subtle.ConstantTimeCompare([]byte(got), want) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

/**
 * readJSON 读请求体到 v, 空请求体等于 {}; 失败时已经回了 400。
 */
func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	err := json.NewDecoder(r.Body).Decode(v)
	if err != nil && !errors.Is(err, io.EOF) {
		http.Error(w, "bad json body: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, v any, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	err = json.NewEncoder(w).Encode(v)
	if err != nil {
		log.Printf("[Warning] write response: %v", err)
	}
}

/**
 * addRoutes 注册 REST 接口, 和 MCP 工具一一对应, 给脚本和 CI 用。
 */
func (s *Service) addRoutes(mux *http.ServeMux) {
	handle := func(pattern string, fn http.HandlerFunc) {
		mux.Handle(pattern, s.auth(fn))
	}

	handle("POST /v1/quote", func(w http.ResponseWriter, r *http.Request) {
		in := quoteInput{}
		if !readJSON(w, r, &in) {
			return
		}
		quotes, err := s.Quote(r.Context(), in.request())
		writeJSON(w, quotesOutput{Quotes: quotes}, err)
	})

	handle("GET /v1/slots", func(w http.ResponseWriter, r *http.Request) {
		slots, err := s.List(r.Context())
		writeJSON(w, slotsOutput{Slots: slots}, err)
	})

	handle("POST /v1/slots", func(w http.ResponseWriter, r *http.Request) {
		in := newSlotInput{}
		if !readJSON(w, r, &in) {
			return
		}
		slot, err := s.Create(r.Context(), in.request())
		writeJSON(w, slot, err)
	})

	handle("POST /v1/slots/{name}/extend", func(w http.ResponseWriter, r *http.Request) {
		in := extendInput{}
		if !readJSON(w, r, &in) {
			return
		}
		slot, err := s.Extend(r.Context(), r.PathValue("name"), in.TTLMinutes)
		writeJSON(w, slot, err)
	})

	handle("DELETE /v1/slots/{name}", func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		err := s.Drop(r.Context(), name)
		writeJSON(w, doneOutput{Done: "dropped " + name}, err)
	})

	handle("GET /v1/volumes", func(w http.ResponseWriter, r *http.Request) {
		volumes, err := s.ListVolumes(r.Context())
		writeJSON(w, volumesOutput{Volumes: volumes}, err)
	})

	handle("POST /v1/volumes/{name}/hibernate", func(w http.ResponseWriter, r *http.Request) {
		volume, err := s.Hibernate(r.Context(), r.PathValue("name"))
		writeJSON(w, volume, err)
	})

	handle("POST /v1/volumes/{name}/move", func(w http.ResponseWriter, r *http.Request) {
		in := moveInput{}
		if !readJSON(w, r, &in) {
			return
		}
		volume, err := s.MoveVolume(r.Context(), r.PathValue("name"), in.Region)
		writeJSON(w, volume, err)
	})

	handle("DELETE /v1/volumes/{name}", func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		err := s.DeleteVolume(r.Context(), name)
		writeJSON(w, doneOutput{Done: "deleted " + name}, err)
	})
}

/**
 * addTools 注册 MCP 工具。
 */
func (s *Service) addTools(server *mcp.Server) {
	mcp.AddTool(server, &mcp.Tool{
		Name:        "quote",
		Description: "Price the cheapest spot machines matching a spec without launching anything. Prices are per hour in the account currency (CNY).",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in quoteInput) (*mcp.CallToolResult, quotesOutput, error) {
		quotes, err := s.Quote(ctx, in.request())
		return nil, quotesOutput{Quotes: quotes}, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name: "new_slot",
		Description: "Launch the cheapest spot machine matching the spec and wait until ssh answers (about 1-2 minutes). " +
			"Log in as root with a configured key, preferably through gleaner's CONNECT relay (CONNECT <name>:22 on the gleaner endpoint); " +
			"the public_ip also answers on port 443 and 22. " +
			"The slot is released automatically at release_at; it can also be reclaimed by the cloud at any time, a persistent volume survives both.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in newSlotInput) (*mcp.CallToolResult, SlotView, error) {
		slot, err := s.Create(ctx, in.request())
		return nil, slot, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "list_slots",
		Description: "List live slots with IP, price, release time and whether the cloud is reclaiming them.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, slotsOutput, error) {
		slots, err := s.List(ctx)
		return nil, slotsOutput{Slots: slots}, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "extend_slot",
		Description: "Set a slot to be released ttl_minutes from now.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in extendInput) (*mcp.CallToolResult, SlotView, error) {
		slot, err := s.Extend(ctx, in.Name, in.TTLMinutes)
		return nil, slot, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "drop_slot",
		Description: "Release a slot now. Its persistent volume stays.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in nameInput) (*mcp.CallToolResult, doneOutput, error) {
		err := s.Drop(ctx, in.Name)
		return nil, doneOutput{Done: "dropped " + in.Name}, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name: "list_volumes",
		Description: "List persistent volumes: attached, idle (a cloud disk billed by size), hibernating, or hibernated (only a snapshot, restored on the next new_slot). " +
			"Idle volumes hibernate automatically at hibernate_at.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, volumesOutput, error) {
		volumes, err := s.ListVolumes(ctx)
		return nil, volumesOutput{Volumes: volumes}, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "hibernate_volume",
		Description: "Start hibernating an idle volume now instead of waiting: snapshot it, then delete the disk once the snapshot is done.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in nameInput) (*mcp.CallToolResult, VolumeView, error) {
		volume, err := s.Hibernate(ctx, in.Name)
		return nil, volume, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name: "move_volume",
		Description: "Copy a hibernated volume's snapshot to another enabled region, e.g. to build in a cheaper region with more spot capacity. " +
			"Runs in the background (state moving, minutes for a few GB); afterwards new_slot with that region restores it there.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in moveInput) (*mcp.CallToolResult, VolumeView, error) {
		volume, err := s.MoveVolume(ctx, in.Name, in.Region)
		return nil, volume, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "delete_volume",
		Description: "Delete a volume's disk and all its snapshots for good. Refused while it is attached.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in nameInput) (*mcp.CallToolResult, doneOutput, error) {
		err := s.DeleteVolume(ctx, in.Name)
		return nil, doneOutput{Done: "deleted " + in.Name}, err
	})
}
