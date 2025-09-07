package service

import (
	"context"
	"errors"
	"time"

	"github.com/qasimhafeez/crypto_price_service/internal/data"
	pb "github.com/qasimhafeez/crypto_price_service/internal/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type PriceService struct {
	pb.UnimplementedPriceServiceServer
	Store *data.PriceStore
}

func NewPriceService(store *data.PriceStore) *PriceService {
	return &PriceService{Store: store}
}

func (ps *PriceService) GetPrice(ctx context.Context, req *pb.PriceRequest) (*pb.PriceResponse, error) {
	if req == nil || req.Symbol == ""{
		return nil, status.Error(codes.InvalidArgument, "symbol required")
	}

	pi, ok := ps.Store.Get(req.Symbol)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "%s symbol not found", req.Symbol)
	}

	return &pb.PriceResponse{
		Symbol: pi.Symbol,
		Price: pi.Price,
		Timestamp: pi.UpdateAt.Unix(),
		Source: pi.Source, 
	}, nil
}

func (ps *PriceService) SubscribePrices(req *pb.PriceRequest, stream pb.PriceService_SubscribePricesServer) error {
	if req == nil || req.Symbol == ""{
		return status.Error(codes.InvalidArgument, "symbol required")
	}

	ctx := stream.Context()
	ch, cancel := ps.Store.Subscribe(ctx, req.Symbol, 64)
	defer cancel()

	var last time.Time
	heartbeat := time.NewTicker(30*time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled){
				return nil
			}
			return ctx.Err()

		case pi, ok := <-ch:
			if !ok {
				return nil
			}
			resp := &pb.PriceResponse{
				Symbol: pi.Symbol,
				Price: pi.Price,
				Timestamp: pi.UpdateAt.Unix(),
				Source: pi.Source,
			}

			if err := stream.Send(resp); err != nil {
				return err
			}

			last = time.Now()
		case <-heartbeat.C:
			// send snapshot if we get no stream from websocket
			if pi, ok := ps.Store.Get(req.Symbol); ok && time.Since(last) >= 25*time.Second{
				resp := &pb.PriceResponse{
					Symbol: pi.Symbol,
					Price: pi.Price,
					Timestamp: pi.UpdateAt.Unix(),
					Source: pi.Source,
				}
				if err := stream.Send(resp); err != nil {
					return err
				}
				last = time.Now()
			}
		}
	}
}
