package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
)

const claimMax = 100

// One kept connection to Systole, with nothing between it and the socket but
// request framing. It measures the server, so it does as little as it can.
type rawConn struct {
	net.Conn
	in   *bufio.Reader
	head string
	out  bytes.Buffer
}

func dialRaw(addr string) *rawConn {
	conn := must(net.Dial("tcp", addr))
	return &rawConn{Conn: conn, in: bufio.NewReaderSize(conn, 64<<10),
		head: " HTTP/1.1\r\nHost: " + addr + "\r\nAuthorization: Bearer " + o.Token + "\r\nContent-Type: application/json\r\nContent-Length: "}
}

func (c *rawConn) call(method, path string, body []byte) (int, []byte) {
	c.out.Reset()
	c.out.WriteString(method + " " + path + c.head + strconv.Itoa(len(body)) + "\r\n\r\n")
	c.out.Write(body)
	must(c.Write(c.out.Bytes()))
	return readAnswer(c.in)
}

func readAnswer(in *bufio.Reader) (int, []byte) {
	line := must(in.ReadString('\n'))
	if len(line) < 12 || !strings.HasPrefix(line, "HTTP/1.1 ") {
		panic("not an HTTP answer: " + line)
	}
	status := must(strconv.Atoi(line[9:12]))
	length := -1
	for {
		line = strings.TrimRight(must(in.ReadString('\n')), "\r\n")
		if line == "" {
			break
		}
		if name, value, _ := strings.Cut(line, ":"); strings.EqualFold(name, "content-length") {
			length = must(strconv.Atoi(strings.TrimSpace(value)))
		}
	}
	if length < 0 {
		panic("answer without a Content-Length")
	}
	body := make([]byte, length)
	must(io.ReadFull(in, body))
	return status, body
}

type rawJob struct {
	Queue   string  `json:"queue"`
	Name    string  `json:"name"`
	Payload payload `json:"payload"`
}
type leased struct {
	ID      string  `json:"id"`
	Lease   string  `json:"lease"`
	Payload payload `json:"payload"`
}
type completion struct {
	ID    string `json:"id"`
	Lease string `json:"lease"`
}
type claimBody struct {
	Queues  []string `json:"queues"`
	Limit   int      `json:"limit"`
	Worker  string   `json:"worker"`
	LeaseMs int      `json:"lease_ms"`
}
type completeBody struct {
	Jobs  []completion `json:"jobs"`
	Claim claimBody    `json:"claim"`
}

func expectOK(status int, body []byte) []byte {
	if status != 200 && status != 201 {
		panic(fmt.Sprintf("HTTP %d: %s", status, body))
	}
	return body
}

// Puts take one connection per lane. Work takes one connection per 100 slots,
// each finishing all it holds and claiming as many in the same request.
func rawHTTP(addr string) adapter {
	lanes := o.C
	if o.Role == "work" {
		lanes = (o.C + claimMax - 1) / claimMax
	}
	conns := make([]*rawConn, lanes)
	for i := range conns {
		conns[i] = dialRaw(addr)
	}
	return adapter{
		put: func(lane int, items []payload) {
			if len(items) == 1 {
				status, body := conns[lane].call("POST", "/v1/jobs", must(json.Marshal(rawJob{"bench", "bench", items[0]})))
				expectOK(status, body)
				return
			}
			batch := struct {
				Jobs []rawJob `json:"jobs"`
			}{make([]rawJob, len(items))}
			for i, p := range items {
				batch.Jobs[i] = rawJob{"bench", "bench", p}
			}
			status, body := conns[lane].call("POST", "/v1/jobs/batch", must(json.Marshal(batch)))
			var answer struct{ Jobs []struct{ ID string } }
			check(json.Unmarshal(expectOK(status, body), &answer))
			if len(answer.Jobs) != len(items) {
				panic("short batch")
			}
		},
		work: func() {
			var finished atomic.Int64
			done := make(chan struct{})
			for i, conn := range conns {
				claim := claimBody{[]string{"bench"}, min(claimMax, o.C-i*claimMax), "bench-" + strconv.Itoa(i), 30000}
				go func() {
					var answer struct {
						Jobs    []leased
						Results []struct{ OK bool }
					}
					for {
						if len(answer.Jobs) == 0 {
							// Waits up to three seconds for a job, so an empty queue costs nothing.
							status, body := conn.call("POST", "/v1/next", must(json.Marshal(claim)))
							check(json.Unmarshal(expectOK(status, body), &answer))
							continue
						}
						ended := completeBody{make([]completion, len(answer.Jobs)), claim}
						for j, job := range answer.Jobs {
							handle(job.Payload)
							ended.Jobs[j] = completion{job.ID, job.Lease}
						}
						answer.Jobs, answer.Results = nil, nil
						status, body := conn.call("POST", "/v1/complete", must(json.Marshal(ended)))
						check(json.Unmarshal(expectOK(status, body), &answer))
						for _, r := range answer.Results {
							if !r.OK {
								panic("refused completion: " + string(body))
							}
						}
						if len(answer.Results) != len(ended.Jobs) {
							panic("missing results")
						}
						if finished.Add(int64(len(ended.Jobs))) == int64(o.N) {
							close(done)
						}
					}
				}()
			}
			<-done
		},
		count: func() int {
			// Its own connection: a lane may be waiting for a job.
			conn := dialRaw(addr)
			defer conn.Close()
			status, body := conn.call("GET", "/v1/queues/bench", nil)
			if status == 404 {
				return 0
			}
			var queue struct {
				Counts struct{ Ready, Active, Waiting, Failed int }
			}
			check(json.Unmarshal(expectOK(status, body), &queue))
			return queue.Counts.Ready + queue.Counts.Active + queue.Counts.Waiting + queue.Counts.Failed
		},
	}
}
