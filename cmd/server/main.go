package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/qasimhafeez/crypto_price_service/internal/config"
	"github.com/qasimhafeez/crypto_price_service/internal/data"
	"github.com/qasimhafeez/crypto_price_service/internal/data/providers"
	pb "github.com/qasimhafeez/crypto_price_service/internal/proto"
	"github.com/qasimhafeez/crypto_price_service/internal/service"
	"google.golang.org/grpc"
)

func main(){
	cfg := config.Parse()
	log.Printf("starting server on %s, provider=%s, symbols=%v", cfg.ListenAddr, cfg.Provider, cfg.Symbols)

	// Build Provider
	var prov providers.Provider
	switch cfg.Provider{
	case config.ProviderCoinGecko:
		prov = providers.NewCoinGecko(cfg.Symbols, cfg.PollInterval)
	case config.ProviderBinanceRest:
		prov = providers.NewBinanceREST(cfg.BinanceSymbols, cfg.PollInterval)
	case config.ProviderBinanceWS:
		prov = providers.NewBinanceWS(cfg.BinanceSymbols)
	default:
		log.Fatalf("unknowns provider: %s", cfg.Provider)
	}

	store := data.NewPriceStore()

	ctx, cancel := signalContext()
	defer cancel()

	// Run Providers
	updates, err := prov.Run(ctx)
	if err != nil {
		log.Fatalf("provider failed to start: %v", err)
	}

	go func(){
		for {
			select {
			case <-ctx.Done():
				return
			case u, ok := <-updates:
				if !ok {
					return
				}
				store.Update(data.PriceInfo{
					Symbol: u.Symbol,
					Price: u.Price,
					UpdateAt: time.Now(),
					Source: u.Source,
				})
			}
		}
	}()

	// grpc server
	lis, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		log.Fatalf("Listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterPriceServiceServer(grpcServer, service.NewPriceService(store))

	// Serve
	go func(){
		log.Printf("gRPC listening on %s", cfg.ListenAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("grpc server stopped: %v", err)
			cancel()
		}
	}()

	<-ctx.Done()
	log.Printf("shutting down ...")
	grpcServer.GracefulStop()
	log.Printf("bye")
}

func signalContext()(context.Context, context.CancelFunc){
	ctx, cancel := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 2)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func(){
		<-sig
		cancel()

		<-sig
		os.Exit(1)
	}()
	return ctx, cancel
}
