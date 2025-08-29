package data

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type PriceInfo struct {
	Symbol string
	Price float64
	UpdateAt time.Time
	Source string
}

type PriceStore struct{
	mu sync.RWMutex
	prices map[string] PriceInfo
	subs map[string]map[int64] chan PriceInfo
	nextSub int64
}

func NewPriceStore() *PriceStore {
	return &PriceStore{
		prices: make(map[string] PriceInfo),
		subs: make(map[string]map[int64]chan PriceInfo),
	}
}

// Returns last price snapshot if present
func (ps *PriceStore) Get(symbol string) (PriceInfo, bool){
	ps.mu.RLock()
	defer ps.mu.RUnlock()

	v, ok := ps.prices[symbol]
	return v, ok
}

func (ps *PriceStore) Update(pi PriceInfo){
	ps.mu.Lock()
	ps.prices[pi.Symbol] = pi

	subs := ps.subs[pi.Symbol]
	var chans []chan PriceInfo
	for _,ch := range subs{
		chans = append(chans, ch)
	}
	ps.mu.Unlock()

	for _, ch := range chans {
		select {
		case ch <- pi:
		default:
		}
	}
}

func (ps *PriceStore) Subscribe(ctx context.Context, symbol string, buf int) (<- chan PriceInfo, func()){
	ch := make(chan PriceInfo, buf)
	id := atomic.AddInt64(&ps.nextSub, 1)

	ps.mu.Lock()
	if ps.subs[symbol] == nil {
		ps.subs[symbol] = make(map[int64]chan PriceInfo)
	}
	ps.subs[symbol][id] = ch

	if pi, ok := ps.prices[symbol]; ok {
		select { case ch <- pi: default: }
	}
	ps.mu.Unlock()

	cancel := func(){
		ps.mu.Lock()
		if m:= ps.subs[symbol]; m != nil {
			if c, ok := m[id]; ok {
				delete(m, id)
				close(c)
			}
			if len(m) == 0 {
				delete(ps.subs, symbol)
			}
		}
		ps.mu.Unlock()
	}

	go func(){
		<-ctx.Done()
		cancel()
	}()
	
	return ch, cancel
}