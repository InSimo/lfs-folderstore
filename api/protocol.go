package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/insimo/lfs-folderstore/util"
)

// SyncWriter wraps a bufio.Writer with a mutex so that concurrent
// goroutines can write complete JSON messages without interleaving.
type SyncWriter struct {
	mu sync.Mutex
	W  *bufio.Writer
}

// NewSyncWriter creates a SyncWriter from a bufio.Writer.
func NewSyncWriter(w *bufio.Writer) *SyncWriter {
	return &SyncWriter{W: w}
}

// WriteAndFlush atomically writes data and flushes the buffer.
func (sw *SyncWriter) WriteAndFlush(data []byte) error {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if _, err := sw.W.Write(data); err != nil {
		return err
	}
	return sw.W.Flush()
}

// Header struct
type Header struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Action struct
type Action struct {
	Href      string            `json:"href"`
	Header    map[string]string `json:"header,omitempty"`
	ExpiresAt time.Time         `json:"expires_at,omitempty"`
}

// TransferError struct
type TransferError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Request struct which can accept anything
type Request struct {
	Event               string                 `json:"event"`
	Operation           string                 `json:"operation"`
	Concurrent          bool                   `json:"concurrent"`
	ConcurrentTransfers int                    `json:"concurrenttransfers"`
	SupportsPipelined   bool                   `json:"supportspipelined"`
	Oid                 string                 `json:"oid"`
	Size                int64                  `json:"size"`
	Path                string                 `json:"path"`
	Action              *Action                `json:"action"`
	Config              map[string]interface{} `json:"config,omitempty"`
}

// InitResponse with response for init
type InitResponse struct {
	Error     *TransferError `json:"error,omitempty"`
	Pipelined bool           `json:"pipelined,omitempty"`
}

// TransferResponse generic transfer response
type TransferResponse struct {
	Event string         `json:"event"`
	Oid   string         `json:"oid"`
	Path  string         `json:"path,omitempty"` // always blank for upload
	Error *TransferError `json:"error,omitempty"`
}

// ProgressResponse blah
type ProgressResponse struct {
	Event          string `json:"event"`
	Oid            string `json:"oid"`
	BytesSoFar     int64  `json:"bytesSoFar"`
	BytesSinceLast int    `json:"bytesSinceLast"`
}

// SendResponse sends an actual response to lfs.
// The SyncWriter ensures atomic write+flush when called from concurrent goroutines.
func SendResponse(r interface{}, writer *SyncWriter, errWriter *bufio.Writer) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	// Line oriented JSON
	b = append(b, '\n')
	if err := writer.WriteAndFlush(b); err != nil {
		return err
	}
	util.WriteToStderr(fmt.Sprintf("Sent message %v", string(b)), errWriter)
	return nil
}

// SendTransferError sends an error back to lfs
func SendTransferError(oid string, code int, message string, writer *SyncWriter, errWriter *bufio.Writer) {
	resp := &TransferResponse{"complete", oid, "", &TransferError{code, message}}
	err := SendResponse(resp, writer, errWriter)
	if err != nil {
		util.WriteToStderr(fmt.Sprintf("Unable to send transfer error: %v\n", err), errWriter)
	}
}

// SendProgress reports progress on operations
func SendProgress(oid string, bytesSoFar int64, bytesSinceLast int, writer *SyncWriter, errWriter *bufio.Writer) {
	resp := &ProgressResponse{"progress", oid, bytesSoFar, bytesSinceLast}
	err := SendResponse(resp, writer, errWriter)
	if err != nil {
		util.WriteToStderr(fmt.Sprintf("Unable to send progress update: %v\n", err), errWriter)
	}
}
