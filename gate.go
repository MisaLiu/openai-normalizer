package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var errLimit = errors.New("buffer limit exceeded")

type bufferBudget struct {
	used  atomic.Int64
	limit int64
}

func (b *bufferBudget) reserve(n int64) bool {
	for {
		old := b.used.Load()
		if n > b.limit-old {
			return false
		}
		if b.used.CompareAndSwap(old, old+n) {
			return true
		}
	}
}

type recordingReader struct {
	source      io.Reader
	data        []byte
	limit       int64
	budget      *bufferBudget
	held        int64
	passthrough bool
}

func (r *recordingReader) Read(p []byte) (int, error) {
	if r.passthrough {
		return r.source.Read(p)
	}
	remaining := r.limit - int64(len(r.data))
	if remaining <= 0 {
		return 0, errLimit
	}
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := r.source.Read(p)
	if n > 0 {
		if !r.budget.reserve(int64(n)) {
			return 0, errLimit
		}
		r.held += int64(n)
		r.data = append(r.data, p[:n]...)
	}
	return n, err
}
func (r *recordingReader) release() {
	if r.held > 0 {
		r.budget.used.Add(-r.held)
		r.held = 0
	}
	r.data = nil
}

type gatedBody struct {
	io.Reader
	original io.Closer
	decoder  io.Closer
	release  func()
	once     sync.Once
}

func (b *gatedBody) Close() error {
	var err error
	b.once.Do(func() {
		if b.decoder != nil {
			_ = b.decoder.Close()
		}
		err = b.original.Close()
		b.release()
	})
	return err
}

// The prefix retains its budget until consumed, rather than releasing memory
// accounting when response headers are committed to a potentially slow client.
type prefixReader struct {
	prefix  *bytes.Reader
	rest    io.Reader
	release func()
	done    bool
}

func (p *prefixReader) Read(dst []byte) (int, error) {
	if !p.done {
		n, err := p.prefix.Read(dst)
		if err != io.EOF {
			return n, err
		}
		p.done = true
		p.prefix = nil
		p.release()
	}
	return p.rest.Read(dst)
}

type sseEvent struct {
	raw        []byte
	name, data string
}

// ReadSlice bounds allocations even when an upstream never sends a newline.
func readEvent(r *bufio.Reader, limit int64) (sseEvent, error) {
	e := sseEvent{}
	var line []byte
	var data []string
	for {
		part, err := r.ReadSlice('\n')
		if int64(len(e.raw))+int64(len(part)) > limit {
			return e, errLimit
		}
		e.raw = append(e.raw, part...)
		line = append(line, part...)
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			return e, err
		}
		text := strings.TrimSuffix(strings.TrimSuffix(string(line), "\n"), "\r")
		line = line[:0]
		if text == "" {
			e.data = strings.Join(data, "\n")
			return e, nil
		}
		if strings.HasPrefix(text, ":") {
			continue
		}
		field, value, _ := strings.Cut(text, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "event":
			e.name = value
		case "data":
			data = append(data, value)
		}
	}
}

func gateResponse(resp *http.Response, c config, budget *bufferBudget) error {
	protocol := protocolFor(resp.Request.URL.Path)
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if protocol == "" || resp.StatusCode < 200 || resp.StatusCode >= 300 || mediaType != "text/event-stream" || resp.Request.Method == http.MethodHead {
		return nil
	}
	started := time.Now()
	original := resp.Body
	recorder := &recordingReader{source: original, limit: c.maxBytes, budget: budget}
	committed := false
	defer func() {
		if !committed {
			recorder.release()
			_ = original.Close()
		}
	}()
	var timer *time.Timer
	var expired atomic.Bool
	timerDone := make(chan struct{})
	if c.maxWait > 0 {
		timer = time.AfterFunc(c.maxWait, func() { expired.Store(true); _ = original.Close(); close(timerDone) })
	}
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				<-timerDone
			}
			timer = nil
		}
	}
	defer stopTimer()
	localError := func(err error) error {
		stopTimer()
		status, code := http.StatusBadGateway, "upstream_connection_error"
		if expired.Load() {
			status, code = http.StatusGatewayTimeout, "output_wait_timeout"
		} else if errors.Is(err, errLimit) {
			code = "buffer_limit_exceeded"
		} else if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			code = "incomplete_stream"
		}
		return &gatewayError{status, code, err}
	}
	var decoded io.Reader = recorder
	var decoder io.ReadCloser
	encoding := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	switch encoding {
	case "", "identity":
	case "gzip":
		var err error
		decoder, err = gzip.NewReader(recorder)
		if err != nil {
			return localError(err)
		}
		decoded = decoder
	case "deflate":
		var err error
		decoder, err = zlib.NewReader(recorder)
		if err != nil {
			return localError(err)
		}
		decoded = decoder
	default:
		return &gatewayError{http.StatusBadGateway, "unsupported_encoding", fmt.Errorf("unsupported SSE encoding")}
	}
	defer func() {
		if !committed && decoder != nil {
			_ = decoder.Close()
		}
	}()
	reader := bufio.NewReaderSize(decoded, 4096)
	class := classifier{protocol: protocol, seen: map[int]bool{}, finished: map[int]bool{}}
	var decodedBytes int64
	for {
		event, err := readEvent(reader, c.maxBytes-decodedBytes)
		start := decodedBytes
		decodedBytes += int64(len(event.raw))
		decision := waiting
		if err == nil {
			decision = class.classify(event.name, event.data)
		}
		if err == io.EOF && len(event.raw) == 0 && class.normalEOF() {
			decision = completed
			err = nil
		}
		if err != nil {
			return localError(err)
		}
		if decision == waiting {
			continue
		}
		stopTimer()
		if expired.Load() {
			return localError(errors.New("output wait expired"))
		}
		var body io.Reader
		if decision == failed && decoder != nil {
			// Decode the remaining stream when dropping a compressed prefix: a
			// suffix of a gzip/deflate stream is not independently decodable.
			// Future decoded reads bypass recording and its pre-output cap.
			recorder.passthrough = true
			body = io.MultiReader(bytes.NewReader(event.raw), reader)
			resp.Header.Del("Content-Encoding")
			// Retained decoder input has already been copied internally.
			recorder.release()
		} else {
			prefix := recorder.data
			if decision == failed {
				prefix = prefix[start:]
			}
			body = &prefixReader{prefix: bytes.NewReader(prefix), rest: original, release: recorder.release}
			// No more reads through the decoder on the original-byte path.
			if decoder != nil {
				_ = decoder.Close()
				decoder = nil
			}
		}
		if decision == failed {
			resp.ContentLength = -1
			for _, name := range []string{"Content-Length", "ETag", "Content-MD5", "Digest", "Content-Digest", "Repr-Digest"} {
				resp.Header.Del(name)
			}
		}
		resp.Body = &gatedBody{Reader: body, original: original, decoder: decoder, release: recorder.release}
		committed = true
		slog.Info("SSE response released", "protocol", protocol, "reason", decisionName(decision), "wait_ms", time.Since(started).Milliseconds(), "buffered_bytes", decodedBytes)
		return nil
	}
}

func decisionName(v verdict) string {
	switch v {
	case output:
		return "output"
	case failed:
		return "error"
	default:
		return "completion"
	}
}
