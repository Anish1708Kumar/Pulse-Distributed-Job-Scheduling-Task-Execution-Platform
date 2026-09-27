package domain

import (
	"time"
)

// WorkerStatus represents the health and registration state of a worker node.
type WorkerStatus string

const (
	WorkerStatusActive   WorkerStatus = "active"
	WorkerStatusDraining WorkerStatus = "draining"
	WorkerStatusDead     WorkerStatus = "dead"
)

// Worker represents a worker node registered in the Pulse cluster.
type Worker struct {
	ID              string       `json:"id"`
	Hostname        string       `json:"hostname"`
	StartedAt       time.Time    `json:"started_at"`
	LastHeartbeatAt time.Time    `json:"last_heartbeat_at"`
	Status          WorkerStatus `json:"status"`
}
