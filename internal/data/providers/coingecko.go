package providers

import (
	"context"
	"net/http"
	"strings"
	"time"
)

type CoinGecko struct{
	Symbol []string
	Interval time.Duration
	client *http.Client
}

func NewCoinGecko(symbols []string, interval time.Duration) *CoinGecko{
	return &CoinGecko{
		Symbol: symbols,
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
	
}
