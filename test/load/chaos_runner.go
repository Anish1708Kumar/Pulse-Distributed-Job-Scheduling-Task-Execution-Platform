package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"
)

type SubmitRequest struct {
	Queue        string          `json:"queue"`
	Payload      json.RawMessage `json:"payload"`
	Priority     int             `json:"priority"`
	MaxRetries   int             `json:"max_retries"`
	DelaySeconds int64           `json:"delay_seconds"`
}

type SubmitResponse struct {
	Job struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	} `json:"job"`
	Created bool `json:"created"`
}

type JobStatusResponse struct {
	Job struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	} `json:"job"`
}

func main() {
	apiURL := flag.String("api", "http://localhost:8080", "Pulse REST API base URL")
	totalJobs := flag.Int("n", 100, "Total jobs to submit")
	concurrency := flag.Int("c", 20, "Client submission concurrency")
	killWorker := flag.Bool("chaos", true, "Kill worker-1 container mid-flight")
	workerContainer := flag.String("container", "pulse-worker-1", "Worker container name to kill")
	flag.Parse()

	fmt.Println("==================================================================")
	fmt.Printf(" Pulse Chaos Load Test: %d jobs across priorities (c=%d)\n", *totalJobs, *concurrency)
	fmt.Printf(" Target API: %s\n", *apiURL)
	fmt.Printf(" Chaos Injection (Kill %s): %v\n", *workerContainer, *killWorker)
	fmt.Println("==================================================================")

	client := &http.Client{Timeout: 5 * time.Second}

	// 1. Check API Health
	resp, err := client.Get(*apiURL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		fmt.Printf("❌ API health check failed: %v\n", err)
		os.Exit(1)
	}
	resp.Body.Close()

	// 2. Submit jobs concurrently across priority tiers
	priorities := []int{30, 20, 10, 0}
	queues := []string{"chaos-orders", "chaos-billing", "chaos-notifications"}

	var jobIDs []string
	var mu sync.Mutex
	var submittedCount atomic.Int32
	var failedSubmissions atomic.Int32

	latencies := make([]time.Duration, *totalJobs)

	jobsCh := make(chan int, *totalJobs)
	for i := 0; i < *totalJobs; i++ {
		jobsCh <- i
	}
	close(jobsCh)

	var wg sync.WaitGroup
	startTime := time.Now()

	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			for idx := range jobsCh {
				q := queues[idx%len(queues)]
				p := priorities[idx%len(priorities)]

				bodyData, _ := json.Marshal(SubmitRequest{
					Queue:        q,
					Priority:     p,
					MaxRetries:   5,
					DelaySeconds: 0,
					Payload:      json.RawMessage(fmt.Sprintf(`{"chaos_idx":%d,"action":"process"}`, idx)),
				})

				reqStart := time.Now()
				req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, *apiURL+"/v1/jobs", bytes.NewReader(bodyData))
				req.Header.Set("Content-Type", "application/json")

				r, err := client.Do(req)
				dur := time.Since(reqStart)
				latencies[idx] = dur

				if err != nil || (r.StatusCode != http.StatusCreated && r.StatusCode != http.StatusOK) {
					failedSubmissions.Add(1)
					if r != nil {
						r.Body.Close()
					}
					continue
				}

				respBytes, _ := io.ReadAll(r.Body)
				r.Body.Close()

				var subResp SubmitResponse
				if err := json.Unmarshal(respBytes, &subResp); err == nil && subResp.Job.ID != "" {
					mu.Lock()
					jobIDs = append(jobIDs, subResp.Job.ID)
					mu.Unlock()
					submittedCount.Add(1)
				}
			}
		}(w)
	}

	wg.Wait()
	submitDuration := time.Since(startTime)

	fmt.Printf("✅ Submitted %d jobs in %v (Failed: %d)\n", submittedCount.Load(), submitDuration, failedSubmissions.Load())

	// 3. Chaos Injection: Kill worker container mid-run if enabled
	if *killWorker {
		time.Sleep(500 * time.Millisecond) // Let workers begin pulling and executing
		fmt.Printf("⚡ [CHAOS] Killing container %s mid-flight via docker kill...\n", *workerContainer)
		cmd := exec.Command("docker", "kill", *workerContainer)
		out, err := cmd.CombinedOutput()
		if err != nil {
			fmt.Printf("⚠️ Docker kill notice: %s (%v)\n", string(out), err)
		} else {
			fmt.Printf("💥 Successfully killed container %s\n", *workerContainer)
		}
	}

	// 4. Poll until all jobs reach terminal succeeded state (Asserting Zero Job Loss)
	fmt.Println("⏳ Waiting for lease expiration, reaper recovery, and execution by surviving workers...")
	timeout := 45 * time.Second
	pollInterval := 2 * time.Second
	deadline := time.Now().Add(timeout)

	var finalSucceeded int
	for time.Now().Before(deadline) {
		succeeded := 0
		mu.Lock()
		ids := append([]string(nil), jobIDs...)
		mu.Unlock()

		for _, id := range ids {
			r, err := client.Get(fmt.Sprintf("%s/v1/jobs/%s", *apiURL, id))
			if err != nil {
				continue
			}
			var statusResp JobStatusResponse
			if err := json.NewDecoder(r.Body).Decode(&statusResp); err == nil {
				if statusResp.Job.Status == "succeeded" {
					succeeded++
				}
			}
			r.Body.Close()
		}

		finalSucceeded = succeeded
		fmt.Printf("   [%s] Progress: %d / %d jobs succeeded\n", time.Now().Format("15:04:05"), succeeded, len(ids))

		if succeeded == len(ids) && len(ids) > 0 {
			break
		}
		time.Sleep(pollInterval)
	}

	fmt.Println("==================================================================")
	fmt.Printf(" Total Submitted: %d\n", len(jobIDs))
	fmt.Printf(" Total Succeeded: %d\n", finalSucceeded)
	if finalSucceeded == len(jobIDs) && len(jobIDs) > 0 {
		fmt.Println(" 🎉 RESULT: SUCCESS! Zero job loss despite worker crash.")
	} else {
		fmt.Printf(" ❌ RESULT: FAILED! %d jobs missing or incomplete.\n", len(jobIDs)-finalSucceeded)
		os.Exit(1)
	}
	fmt.Println("==================================================================")
}
