package providers

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)


type BinanceWS struct {
	Symbols []string
}

func NewBinanceWS(symbols []string) *BinanceWS {
	return &BinanceWS{Symbols: symbols}
}

func (b *BinanceWS) Run(ctx context.Context) (<-chan Update, error) {
	out := make(chan Update, 128)

	var parts []string
	for _, s := range b.Symbols {
		parts = append(parts, strings.ToLower(s)+"@trade")
	}
	url := "wss://stream.binance.com:9443/stream?streams=" + strings.Join(parts, "/")

	dialer := websocket.Dialer{
		HandshakeTimeout: 8*time.Second,
	}

	conn, _, err := dialer.Dial(ctx, url, nil)
	if err != nil {
		close(out)
		return out, fmt.Errorf("binance-ws error: %w", err)
	}

	go func (){
		defer close(out)
		defer conn.Close()

		conn.SetReadLimit(1 << 20)
		
	}()
}