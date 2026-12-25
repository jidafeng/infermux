package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
)

// CopyStream copies chunks from src to dst, flushing every chunk immediately so SSE
// tokens stream without buffering. It invokes onFirstByte once before flushing the
// first non-empty chunk and stops cleanly when ctx is cancelled.
func CopyStream(ctx context.Context, dst http.ResponseWriter, src io.Reader, onFirstByte func()) error {
	buf := make([]byte, 4096)
	flusher, canFlush := dst.(http.Flusher)
	firstByteSent := false

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		n, readErr := src.Read(buf)
		if n > 0 {
			if !firstByteSent {
				firstByteSent = true
				if onFirstByte != nil {
					onFirstByte()
				}
			}
			if _, writeErr := dst.Write(buf[:n]); writeErr != nil {
				return writeErr
			}
			if canFlush {
				flusher.Flush()
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return readErr
		}
	}
}
