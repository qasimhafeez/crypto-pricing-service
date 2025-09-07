package providers

import (
	"context"
	"encoding/json"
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

	conn, _, err := dialer.DialContext(ctx, url, nil)
	if err != nil {
		close(out)
		return out, fmt.Errorf("binance-ws error: %w", err)
	}

	go func (){
		defer close(out)
		defer conn.Close()

		conn.SetReadLimit(1 << 20)
		_ = conn.SetReadDeadline(time.Now().Add(60*time.Second))
		conn.SetPongHandler(func(string) error {
			_ = conn.SetReadDeadline(time.Now().Add(60*time.Second))
			return nil
		})

		// hearbeat
		go func(){
			t := time.NewTicker(20*time.Second)
			defer t.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					_ = conn.WriteControl(websocket.PingMessage, []byte("ping"), time.Now().Add(5*time.Second))
				}
			}
		}()

		type tradePayload struct {
			Data struct{
				S string `json:"s"`
				P string `json:"p"`
			} `json:"data"`
		}
		for {
			select {
			case <-ctx.Done():
				return
			default:
				_, msg, err := conn.ReadMessage()
				if err != nil {
					return
				}

				var tp tradePayload
				if err := json.Unmarshal(msg, &tp); err != nil {
					continue
				}

				var price float64
				fmt.Sscanf(tp.Data.P, "%f", &price)
				if price == 0 {
					continue
				}

				canon := tp.Data.S
				if strings.HasSuffix(canon, "USDT"){
					canon = strings.TrimSuffix(canon, "USDT") + "-USD"
				}
				select {
				case out <- Update{Symbol: canon, Price: price, Source: "binance-ws"}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}
