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
	// 三个入口共用的说明
	MaxInterruptionRate float64 `json:"max_interruption_rate,omitempty" jsonschema:"skip offerings whose recent interruption rate (0-1, as in quote) is above this or unknown; 0 or omitted means no limit"`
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

		MaxInterruptionRate: in.MaxInterruptionRate,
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

	MaxInterruptionRate float64  `json:"max_interruption_rate,omitempty" jsonschema:"skip offerings whose recent interruption rate (0-1, as in quote) is above this or unknown; 0 or omitted means no limit"`
	Services            []string `json:"services,omitempty" jsonschema:"cluster services configured in gleaner (e.g. registry) to reach from the slot; each listens on 127.0.0.1:<port> of the slot as returned in services, tunnelled back through gleaner"`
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

			MaxInterruptionRate: in.MaxInterruptionRate,
		},
		TTLMinutes: in.TTLMinutes,
		Volume:     in.Volume,
		VolumeGiB:  in.VolumeGiB,
		Owner:      in.Owner,
		Services:   in.Services,
	}
	if in.SSHPublicKey != "" {
		req.SSHKeys = []string{in.SSHPublicKey}
	}
	return req
}

type startJobInput struct {
	Name            string  `json:"name" jsonschema:"job name, also the name of its persistent volume mounted at /work (created when missing, with volume_gib); one job per volume"`
	VolumeGiB       int     `json:"volume_gib,omitempty" jsonschema:"size of the volume when it does not exist yet, at least 20"`
	Region          string  `json:"region,omitempty" jsonschema:"enabled region, default the first one; ignored for an existing volume, which pins its zone"`
	Zone            string  `json:"zone,omitempty" jsonschema:"zone for a new volume, default the cheapest; an existing volume stays in its own zone"`
	Protect         *bool   `json:"protect,omitempty" jsonschema:"launch slots with the 1 hour protection and rotate before it ends, default true; false is cheaper and relies only on the 5 minute reclaim notice"`
	CPU             int     `json:"cpu,omitempty" jsonschema:"minimum vCPUs"`
	MemoryGiB       float64 `json:"memory_gib,omitempty" jsonschema:"minimum memory in GiB"`
	Arch            string  `json:"arch,omitempty" jsonschema:"amd64 (default) or arm64"`
	InstanceType    string  `json:"instance_type,omitempty" jsonschema:"exact instance type"`
	OS              string  `json:"os,omitempty" jsonschema:"linux (default) or windows; a volume only mounts on the system that formatted it"`
	GPU             bool    `json:"gpu,omitempty" jsonschema:"only types with a GPU; windows slots get the GRID driver before the job starts"`
	Hibernate       bool    `json:"hibernate,omitempty" jsonschema:"turn the volume into a snapshot as soon as the job stops for any reason; start_job again restores it in the cheapest zone of its region. The job then only remains in the board post"`
	Run             string  `json:"run,omitempty" jsonschema:"on linux a bash script run as root in /work (run.sh), on windows a PowerShell script run as SYSTEM in W:\\ (run.ps1); it must pick up where the previous run stopped, exit 0 means the job is done and non-zero means it failed. Omit run and checkpoint to resume a stopped or stalled job with the scripts already on the volume"`
	Checkpoint      string  `json:"checkpoint,omitempty" jsonschema:"script in the same language as run, called while run is still alive when its slot must go (reclaim notice, rotation before the 1 hour protection ends, deadline, budget, stop); it must leave the volume resumable within 170 s, after it run's processes are killed (on windows no signal reaches run first, so checkpoint stops the work itself). New scripts are drilled once: after 90 s of run gleaner checkpoints and resumes on another slot"`
	DeadlineMinutes int     `json:"deadline_minutes,omitempty" jsonschema:"checkpoint and stop this many minutes after start, default 360, at most 10080"`
	Budget          float64 `json:"budget" jsonschema:"checkpoint and stop once the job's slots have cost this many CNY in total"`
	Notify          string  `json:"notify" jsonschema:"coin namespace of the calling session; when the job ends or stalls gleaner posts to the coin board with this tag"`
	Owner           string  `json:"owner,omitempty" jsonschema:"free-form label recorded on the slots, default job:<name>"`

	MaxInterruptionRate float64  `json:"max_interruption_rate,omitempty" jsonschema:"launch slots only from offerings whose recent interruption rate (0-1, as in quote) is at most this; 0 or omitted means no limit"`
	Services            []string `json:"services,omitempty" jsonschema:"cluster services configured in gleaner (e.g. registry) that every slot of the job reaches on 127.0.0.1:<port>, as in new_slot"`
}

func (in startJobInput) request() JobRequest {
	return JobRequest{
		Name:            in.Name,
		VolumeGiB:       in.VolumeGiB,
		Region:          in.Region,
		Zone:            in.Zone,
		Protect:         protected(in.Protect),
		CPU:             in.CPU,
		MemoryGiB:       in.MemoryGiB,
		Arch:            in.Arch,
		InstanceType:    in.InstanceType,
		OS:              in.OS,
		GPU:             in.GPU,
		Hibernate:       in.Hibernate,
		Run:             in.Run,
		Checkpoint:      in.Checkpoint,
		DeadlineMinutes: in.DeadlineMinutes,
		Budget:          in.Budget,
		Notify:          in.Notify,
		Owner:           in.Owner,
		Services:        in.Services,

		MaxInterruptionRate: in.MaxInterruptionRate,
	}
}

type jobsOutput struct {
	Jobs []JobView `json:"jobs"`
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

type servicesInput struct {
	Name     string   `json:"name" jsonschema:"slot name"`
	Services []string `json:"services" jsonschema:"configured cluster services to add; the ones already connected stay"`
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
	go s.ResumeJobs(ctx)
	go s.RunTunnels(ctx)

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

	handle("POST /v1/slots/{name}/services", func(w http.ResponseWriter, r *http.Request) {
		in := servicesInput{}
		if !readJSON(w, r, &in) {
			return
		}
		slot, err := s.AddServices(r.Context(), r.PathValue("name"), in.Services)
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

	handle("POST /v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		in := startJobInput{}
		if !readJSON(w, r, &in) {
			return
		}
		job, err := s.StartJob(r.Context(), in.request())
		writeJSON(w, job, err)
	})

	handle("GET /v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		jobs, err := s.ListJobs(r.Context())
		writeJSON(w, jobsOutput{Jobs: jobs}, err)
	})

	handle("GET /v1/jobs/{name}", func(w http.ResponseWriter, r *http.Request) {
		job, err := s.JobStatus(r.Context(), r.PathValue("name"))
		writeJSON(w, job, err)
	})

	handle("POST /v1/jobs/{name}/stop", func(w http.ResponseWriter, r *http.Request) {
		job, err := s.StopJob(r.Context(), r.PathValue("name"))
		writeJSON(w, job, err)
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
		Name:        "add_services",
		Description: "Connect more configured cluster services (e.g. registry) to a live slot, each on 127.0.0.1:<port> of the slot as returned in services.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in servicesInput) (*mcp.CallToolResult, SlotView, error) {
		slot, err := s.AddServices(ctx, in.Name, in.Services)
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

	mcp.AddTool(server, &mcp.Tool{
		Name: "start_job",
		Description: "Hand gleaner a long Linux job on spot machines and get notified on the coin board when it ends. " +
			"gleaner launches a protected slot with the job's volume at /work, runs the run script under a watchdog, and keeps it going across machines: " +
			"before the 1 hour protection ends, or on a reclaim notice, the checkpoint script runs and the job resumes on a new slot with the same volume. " +
			"It stops at done, failure, deadline, budget, stop_job, or when no slot can be launched in the volume's zone (stalled). " +
			"Returns after the first slot is running (1-2 minutes); logs are in /work/.gleaner/run.log.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in startJobInput) (*mcp.CallToolResult, JobView, error) {
		job, err := s.StartJob(ctx, in.request())
		return nil, job, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "job_status",
		Description: "Show one job: phase, current slot, spend, rotations, recent events, and the last lines of run.log while a slot is up.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in nameInput) (*mcp.CallToolResult, JobView, error) {
		job, err := s.JobStatus(ctx, in.Name)
		return nil, job, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "list_jobs",
		Description: "List jobs, running and finished, as recorded on their volumes.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, jobsOutput, error) {
		jobs, err := s.ListJobs(ctx)
		return nil, jobsOutput{Jobs: jobs}, err
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "stop_job",
		Description: "Stop a job: its slot runs the checkpoint script, then is dropped and the session is notified. The volume stays; start_job without run resumes it later.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in nameInput) (*mcp.CallToolResult, JobView, error) {
		job, err := s.StopJob(ctx, in.Name)
		return nil, job, err
	})
}
