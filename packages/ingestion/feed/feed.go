// Package feed yields raw MarketEvents from a length-delimited protobuf stream.
package feed

import (
	"bufio"
	"context"
	"io"
	"net"
	"sync"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"google.golang.org/protobuf/encoding/protodelim"
)

// Feed yields market events. Next blocks until an event is available, the
// context is cancelled, or the feed is exhausted (returning io.EOF).
type Feed interface {
	Next(ctx context.Context) (*marketintelv1.MarketEvent, error)
	Close() error
}

// ReaderFeed decodes length-delimited protobuf MarketEvent messages from an io.Reader.
type ReaderFeed struct {
	r    *bufio.Reader
	stop io.Closer

	once     sync.Once
	closeErr error
}

func NewReaderFeed(r io.Reader) *ReaderFeed {
	return &ReaderFeed{r: bufio.NewReader(r)}
}

func NewReaderFeedCloser(r io.Reader, c io.Closer) *ReaderFeed {
	return &ReaderFeed{r: bufio.NewReader(r), stop: c}
}

func (f *ReaderFeed) Next(ctx context.Context) (*marketintelv1.MarketEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	event := &marketintelv1.MarketEvent{}
	if err := protodelim.UnmarshalFrom(f.r, event); err != nil {
		return nil, err
	}
	return event, nil
}

func (f *ReaderFeed) Close() error {
	f.once.Do(func() {
		if f.stop != nil {
			f.closeErr = f.stop.Close()
		}
	})
	return f.closeErr
}

// DialFeed connects to a market feed at addr and returns a ReaderFeed backed by
// the connection.
func DialFeed(ctx context.Context, network, addr string) (*ReaderFeed, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return NewReaderFeedCloser(conn, conn), nil
}

// MultiFeed fans in several feeds. Next returns events from any of them and
// returns io.EOF once every underlying feed is exhausted.
type MultiFeed struct {
	feeds []Feed

	once      sync.Once
	events    chan feedResult
	remaining int
}

type feedResult struct {
	event *marketintelv1.MarketEvent
	err   error
}

func NewMultiFeed(feeds ...Feed) *MultiFeed {
	return &MultiFeed{
		feeds:     feeds,
		events:    make(chan feedResult, len(feeds)),
		remaining: len(feeds),
	}
}

func (f *MultiFeed) start(ctx context.Context) {
	f.once.Do(func() {
		for _, feed := range f.feeds {
			go f.pump(ctx, feed)
		}
	})
}

func (f *MultiFeed) pump(ctx context.Context, feed Feed) {
	for {
		event, err := feed.Next(ctx)
		select {
		case f.events <- feedResult{event: event, err: err}:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

func (f *MultiFeed) Next(ctx context.Context) (*marketintelv1.MarketEvent, error) {
	f.start(ctx)

	for f.remaining > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case res := <-f.events:
			if res.err != nil {
				if res.err != io.EOF {
					f.Close()
					return nil, res.err
				}
				f.remaining--
				continue
			}
			return res.event, nil
		}
	}
	return nil, io.EOF
}

func (f *MultiFeed) Close() error {
	var firstErr error
	for _, feed := range f.feeds {
		if err := feed.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
