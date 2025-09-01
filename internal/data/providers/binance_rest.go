package providers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type BinanceREST struct {
	Symbols []string
	Interval time.Duration
	client *http.Client
}

func NewBinanceREST(symbols []string, interval time.Duration) *BinanceREST {
	return &BinanceREST{
		Symbols: symbols,
		Interval: interval,
		client: &http.Client{Timeout: 6*time.Second},
	}
}

func (b *BinanceREST) Run(ctx context.Context) (<-chan Update, error){
	out := make(chan Update, 128)

	go func(){
		defer close(out)
		t := time.NewTicker(b.Interval)
		defer t.Stop()

		for{
			select{
			case <-ctx.Done():
				return
			case <-t.C:
				for _, sym := range b.Symbols{
					req, _ := http.NewRequestWithContext(ctx,
						http.MethodGet,
						fmt.Sprintf("https://api.binance.com/api/v3/ticker/price?symbol=%s", sym),
						nil)

					resp, err := b.client.Do(req)
					if err != nil {
						continue
					}

					body, _ := io.ReadAll(resp.Body)
					resp.Body.Close()

					var obj struct {
						Symbol string `json:"symbol"`
						Price string `json:"price"`
					}

					if err := json.Unmarshal(body, &obj); err != nil {
						continue
					}

					var p float64
					fmt.Sscanf(obj.Price, "%f", &p)

					canon := obj.Symbol
					if len(canon) > 4 && canon[len(canon)-4:] == "USDT"{
						base := canon[:len(canon)-4]
						canon = base + "-USD"
					}

					select {
					case out <- Update{Symbol: canon, Price: p, Source: "binance-rest"}:
					case <-ctx.Done():
						return
					}
				}
			}
		}
	}()
	return out, nil
}