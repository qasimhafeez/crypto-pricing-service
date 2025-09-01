package providers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type CoinGecko struct{
	Symbols []string
	Interval time.Duration
	client *http.Client
}

func NewCoinGecko(symbols []string, interval time.Duration) *CoinGecko{
	return &CoinGecko{
		Symbols: symbols,
		Interval: interval,
		client: &http.Client{Timeout: 8*time.Second},
	}
}

func cgMap(sym string) (id string, vs string, ok bool){
	parts := strings.Split(sym, "-")
	if len(parts) != 2 {return "", "", false}

	vs = strings.ToLower(parts[1])
	switch strings.ToUpper(parts[0]){
	case "BTC": id = "bitcoin"
	case "ETH": id = "ethereum"
	case "XRP": id = "ripple"
	case "SOL": id = "solana"
	case "ADA": id = "cardano"
	default: return "", "", false
	}
	return id, vs, true
}

func (cg *CoinGecko) Run(ctx context.Context) (<-chan Update, error){
	out := make(chan Update, 120)

	type reqKey struct { id, vs, canon string }
	
	var reqs []reqKey
	for _, s := range cg.Symbols{
		if id, vs, ok := cgMap(s); ok {
			reqs = append(reqs, reqKey{id, vs, s})
		}
	}

	if len(reqs) == 0 {
		// close channel
		close(out)
		return out, fmt.Errorf("CoinGecko: no mappable symbols from %v", cg.Symbols)
	}

	go func(){
		// close channel
		defer close(out)

		tick := time.NewTicker(cg.Interval)
		defer tick.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				byVs := map[string][] reqKey{}
				for _, r := range reqs{
					byVs[r.vs] = append(byVs[r.vs], r)
				}

				for vs, list := range byVs{
					ids := []string {}
					idx := map[string]reqKey{}
					for _, r := range list{
						ids = append(ids, r.id)
						idx[r.id] = r
					}

					q := url.Values{}
					q.Set("ids", strings.Join(ids, ","))
					q.Set("vs_currencies", vs)

					req, _ := http.NewRequestWithContext(
						ctx,
						http.MethodGet,
						"https://api.coingecko.com/api/v3/simple/price?"+q.Encode(),
						nil)

					resp, err := cg.client.Do(req)
					if err != nil {
						continue
					}

					body, _ := io.ReadAll(resp.Body)

					var parsed map[string]map[string]float64
					if err := json.Unmarshal(body, &parsed); err != nil {
						continue
					}

					for id, m := range parsed {
						price, ok := m[vs]
						if !ok { continue }
						r := idx[id]

						select {
						case out <- Update{Symbol: r.canon, Price: price, Source: "coingecko"}:
						case <-ctx.Done():
							return
						}
					}
				}
			}
		}
	}()

	return out, nil
}
