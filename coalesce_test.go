package yamux

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// recordingConn records the size of every write. Writes block until release is closed.
type recordingConn struct {
	net.Conn
	started chan struct{}
	release chan struct{}
	once    sync.Once

	mx     sync.Mutex
	writes []int
}

func (c *recordingConn) Write(b []byte) (int, error) {
	c.once.Do(func() { close(c.started) })
	<-c.release
	c.mx.Lock()
	c.writes = append(c.writes, len(b))
	c.mx.Unlock()
	return c.Conn.Write(b)
}

func TestCoalesceQueuedFrames(t *testing.T) {
	const maxWrite = 16 * 1024
	for _, tc := range []struct {
		name              string
		frameSize, frames int
		maxWrites         int
	}{
		{"small", 100, 50, 2},
		{"spanning batches", 3000, 20, 6},
		{"full frames", maxWrite - headerSize, 5, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c1, c2 := testConn()
			rec := &recordingConn{Conn: c1, started: make(chan struct{}), release: make(chan struct{})}
			conf := testConfNoKeepAlive()
			conf.MaxMessageSize = maxWrite
			client, err := Client(rec, conf, nil)
			require.NoError(t, err)
			defer client.Close()
			server, err := Server(c2, conf, nil)
			require.NoError(t, err)
			defer server.Close()

			str, err := client.OpenStream(context.Background())
			require.NoError(t, err)
			<-rec.started // the send loop is now blocked in Write, so frames queue up

			var want []byte
			for i := range tc.frames {
				frame := bytes.Repeat([]byte{byte(i)}, tc.frameSize)
				want = append(want, frame...)
				_, err := str.Write(frame)
				require.NoError(t, err)
			}
			require.NoError(t, str.CloseWrite())
			rec.mx.Lock()
			blocked := len(rec.writes)
			rec.mx.Unlock()
			require.Zero(t, blocked)
			close(rec.release)

			sstr, err := server.AcceptStream()
			require.NoError(t, err)
			got, err := io.ReadAll(sstr)
			require.NoError(t, err)
			require.True(t, bytes.Equal(want, got), "stream data was corrupted")

			rec.mx.Lock()
			defer rec.mx.Unlock()
			// Besides the queued frames, allow for the write that was already in
			// progress, the frame that opens the stream, and a pong.
			require.LessOrEqual(t, len(rec.writes), tc.maxWrites+3, "writes: %v", rec.writes)
			for _, n := range rec.writes {
				require.LessOrEqual(t, n, max(maxWrite, tc.frameSize+headerSize))
			}
		})
	}
}
