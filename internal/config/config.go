package config

import (
	"os"
	"strings"
	"time"
)

type Provider string

const (
	ProviderCoinGecko Provider = "coingecko"
	ProviderBinanceWS Provider = "binance-ws"
	ProviderBinanceRest Provider = "binance-rest"
)

type Config struct {
	ListenAddr string
	Provider Provider
	PollInterval time.Duration
	Symbols []string
	BinanceSymbols []string
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v !="" {
		return v
	}
	return def
}

func Parse() Config {
	addr := getenv("LISTEN_ADDR", ":8080")
	prov := Provider(getenv("PROVIDER", string(ProviderCoinGecko)))
	pi := getenv("POLL_INTERVAL", "3s")
	d,_ := time.ParseDuration(pi)

	syms := getenv("SYMBOLS", "BTC-USD,ETH-USD")
	var symlist []string
	for _, s := range strings.Split(syms, ","){
		s = strings.TrimSpace(s)
		if s != "" {
			symlist = append(symlist, s)
		}
	}

	var binanceList []string
	for _, c := range symlist {
		x := strings.ReplaceAll(c, "-", "")
		x = strings.ReplaceAll(x, "UST", "USDT")
		binanceList = append(binanceList, x)
	}

	return Config{
		ListenAddr: addr,
		Provider: prov,
		PollInterval: d,
		Symbols: symlist,
		BinanceSymbols: binanceList,
	}
}