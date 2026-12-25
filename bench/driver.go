package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	bean "github.com/beanstalkd/go-beanstalk"
	fakt "github.com/contribsys/faktory/client"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

type options struct {
	RiverFetchCooldownMs                     int
	Tool, Role, Token                        string
	Port, N, C, Pad, Rate, Warm, Batch, Pool int
	Recovery                                 bool
}

type payload struct {
	ID   int    `json:"id"`
	Sent int64  `json:"sent"`
	Data string `json:"data"`
}

func (payload) Kind() string { return "bench" }

var o options
var ctx = context.Background()
var pad string
var mu sync.Mutex
var seen = map[int]bool{}
var corrupt int
var latency []int64

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func must[T any](v T, err error) T { check(err); return v }
func emit(v any)                   { check(json.NewEncoder(os.Stdout).Encode(v)) }

func handle(p payload) {
	now := time.Now().UnixMicro()
	mu.Lock()
	defer mu.Unlock()
	if p.Data != pad || p.ID < 0 || (!o.Recovery && p.ID >= o.N) || seen[p.ID] {
		panic(fmt.Sprintf("invalid or duplicate job %d", p.ID))
	}
	seen[p.ID] = true
	if o.Rate > 0 && p.ID >= o.Warm {
		latency = append(latency, now-p.Sent)
	}
}

// A server restarted after SIGKILL can return a damaged body. Count it instead
// of stopping: its ID is unknown, so a confirmed job shows up as missing.
func handleRaw(body []byte) {
	var p payload
	err := json.Unmarshal(body, &p)
	if o.Recovery && (err != nil || p.Data != pad) {
		mu.Lock()
		defer mu.Unlock()
		corrupt++
		return
	}
	check(err)
	handle(p)
}

type adapter struct {
	put   func(int, []payload)
	work  func()
	count func() int
}
type worker struct{ river.WorkerDefaults[payload] }

func (*worker) Work(_ context.Context, j *river.Job[payload]) error { handle(j.Args); return nil }

func postgres(addr string) adapter {
	pool := must(pgxpool.New(ctx, fmt.Sprintf("postgres://postgres:%s@%s/postgres?sslmode=disable&pool_max_conns=%d", o.Token, addr, o.Pool)))
	driver := riverpgxv5.New(pool)
	migrator := must(rivermigrate.New(driver, nil))
	must(migrator.Migrate(ctx, rivermigrate.DirectionUp, nil))
	// The producer also uses FetchCooldown to rate-limit NOTIFY.
	config := &river.Config{
		FetchCooldown: time.Duration(o.RiverFetchCooldownMs) * time.Millisecond,
		Logger:        slog.New(slog.NewTextHandler(os.Stderr, nil)),
	}
	if o.Role == "work" {
		config.Workers = river.NewWorkers()
		river.AddWorker(config.Workers, &worker{})
		config.Queues = map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: o.C}}
	}
	client := must(river.NewClient(driver, config))
	return adapter{
		put: func(_ int, items []payload) {
			if len(items) == 1 {
				must(client.Insert(ctx, items[0], nil))
				return
			}
			jobs := make([]river.InsertManyParams, len(items))
			for i, p := range items {
				jobs[i].Args = p
			}
			if must(client.InsertManyFast(ctx, jobs)) != len(items) {
				panic("short COPY")
			}
		},
		work: func() {
			events, cancel := client.SubscribeConfig(&river.SubscribeConfig{Kinds: []river.EventKind{river.EventKindJobCompleted, river.EventKindJobFailed}, ChanSize: o.N})
			defer cancel()
			check(client.Start(ctx))
			for range o.N {
				if e := <-events; e.Kind != river.EventKindJobCompleted {
					panic("failed job")
				}
			}
		},
		count: func() int {
			var n int
			check(pool.QueryRow(ctx, "select count(*) from river_job where state <> 'completed'").Scan(&n))
			return n
		},
	}
}

func parallel(fn func(int)) {
	var wg sync.WaitGroup
	for i := range o.C {
		wg.Go(func() { fn(i) })
	}
	wg.Wait()
}

// Reserve exactly N units of work so no lane waits on an empty queue.
func consume(fn func(int)) func() {
	return func() {
		var ticket atomic.Int64
		parallel(func(lane int) {
			for ticket.Add(1) <= int64(o.N) {
				fn(lane)
			}
		})
	}
}
func beanstalk(addr string) adapter {
	clients := make([]*bean.Conn, o.C)
	parallel(func(i int) { clients[i] = must(bean.Dial("tcp", addr)) })
	return adapter{
		put: func(i int, items []payload) { must(clients[i].Put(must(json.Marshal(items[0])), 1024, 0, time.Minute)) },
		work: consume(func(i int) {
			id, body, err := clients[i].Reserve(time.Minute)
			check(err)
			handleRaw(body)
			check(clients[i].Delete(id))
		}),
		count: func() int {
			stats := must(clients[0].Stats())
			total := 0
			for _, s := range []string{"ready", "reserved", "delayed", "buried"} {
				total += must(strconv.Atoi(stats["current-jobs-"+s]))
			}
			return total
		},
	}
}
func faktory(addr string) adapter {
	if o.Role == "work" {
		fakt.RandomProcessWid = fakt.RandomJid()
	}
	clients := make([]*fakt.Client, o.C)
	server := fakt.Server{Address: addr}
	parallel(func(i int) { clients[i] = must(server.Open()) })
	return adapter{
		put: func(i int, items []payload) {
			if len(items) == 1 {
				check(clients[i].Push(fakt.NewJob("bench", items[0])))
				return
			}
			jobs := make([]*fakt.Job, len(items))
			for j, p := range items {
				jobs[j] = fakt.NewJob("bench", p)
			}
			if errs := must(clients[i].PushBulk(jobs)); len(errs) > 0 {
				panic(errs)
			}
		},
		work: consume(func(i int) {
			job := must(clients[i].Fetch("default"))
			for job == nil {
				job = must(clients[i].Fetch("default"))
			}
			args := job.Args[0].(map[string]any)
			handle(payload{int(args["id"].(float64)), int64(args["sent"].(float64)), args["data"].(string)})
			check(clients[i].Ack(job.Jid))
		}),
		count: func() int {
			state := must(clients[0].CurrentState()).Data
			total := int(state.TotalEnqueued)
			for _, v := range state.Sets {
				total += int(v)
			}
			return total
		},
	}
}

func rss(peak bool) int64 {
	if runtime.GOOS == "linux" {
		// getrusage can include the parent's high water mark before exec.
		field := "VmRSS:"
		if peak {
			field = "VmHWM:"
		}
		for _, line := range strings.Split(string(must(os.ReadFile("/proc/self/status"))), "\n") {
			if strings.HasPrefix(line, field) {
				return must(strconv.ParseInt(strings.Fields(line)[1], 10, 64))
			}
		}
		panic("missing RSS in process status")
	}
	var usage syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	if runtime.GOOS == "darwin" {
		return usage.Maxrss / 1024
	}
	return usage.Maxrss
}

// User and system time of this process, in seconds.
func cpu() float64 {
	var usage syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano()).Seconds()
}

func main() {
	check(json.Unmarshal([]byte(os.Args[1]), &o))
	pad = strings.Repeat("x", o.Pad)
	a := map[string]func(string) adapter{"river": postgres, "beanstalkd": beanstalk, "faktory": faktory, "http": rawHTTP}[o.Tool](fmt.Sprintf("127.0.0.1:%d", o.Port))
	result := map[string]any{"idle": rss(false)}
	switch o.Role {
	case "count":
		result["count"] = a.count()
	case "crash":
		for id := 0; ; id++ {
			a.put(0, []payload{{id, time.Now().UnixMicro(), pad}})
			emit(id)
		}
	case "work":
		emit("ready")
		start, used := time.Now(), cpu()
		a.work()
		result["seconds"], result["cpu"] = time.Since(start).Seconds(), cpu()-used
		if len(seen)+corrupt != o.N || a.count() != 0 {
			panic("incomplete drain")
		}
		result["verified"] = len(seen)
		if o.Recovery {
			ids := []int{}
			for id := range seen {
				ids = append(ids, id)
			}
			result["ids"] = ids
			result["corrupt"] = corrupt
		}
		if o.Rate > 0 {
			result["latency"] = latency
		}
	case "put":
		var lag atomic.Int64
		send := func(from, end int) float64 {
			var next atomic.Int64
			next.Store(int64(from))
			start := time.Now()
			parallel(func(lane int) {
				for {
					first := int(next.Add(int64(o.Batch))) - o.Batch
					if first >= end {
						return
					}
					if o.Rate > 0 {
						due := start.Add(time.Duration(first) * time.Second / time.Duration(o.Rate))
						time.Sleep(time.Until(due))
						late := time.Since(due).Microseconds()
						for old := lag.Load(); old < late && !lag.CompareAndSwap(old, late); old = lag.Load() {
						}
					}
					items := make([]payload, o.Batch)
					sent := time.Now().UnixMicro()
					for i := range items {
						items[i] = payload{first + i, sent, pad}
					}
					a.put(lane, items)
				}
			})
			return time.Since(start).Seconds()
		}
		if o.Rate == 0 {
			send(0, o.Warm)
			used := cpu()
			result["seconds"] = send(o.Warm, o.N)
			result["cpu"] = cpu() - used
		} else {
			result["seconds"] = send(0, o.N)
			result["lagMs"] = float64(lag.Load()) / 1000
		}
	}
	result["peak"] = rss(true)
	emit(result)
}
