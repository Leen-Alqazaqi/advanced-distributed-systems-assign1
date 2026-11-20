// stock-server: a small live stock-price gRPC service (Part 2).
//
//	GetQuote    - unary
//	WatchQuotes - server streaming
//	PlaceOrders - client streaming
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "ads-a1/proto/stockpb"
)

// market keeps the current price of every symbol and moves it randomly.
type market struct {
	mu     sync.RWMutex
	prices map[string]float64
	open   map[string]float64 // price when the server started
}

func newMarket() *market {
	start := map[string]float64{"AAPL": 228.50, "GOOG": 176.20, "TSLA": 251.40, "NVDA": 139.80, "MSFT": 415.10}
	m := &market{prices: map[string]float64{}, open: map[string]float64{}}
	for s, p := range start {
		m.prices[s], m.open[s] = p, p
	}
	return m
}

// run updates every price with a small random step (random walk).
func (m *market) run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.mu.Lock()
			for s, p := range m.prices {
				p *= 1 + (rand.Float64()-0.5)*0.004 // +-0.2%
				m.prices[s] = p
			}
			m.mu.Unlock()
		}
	}
}

func (m *market) quote(symbol string) (*pb.Quote, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.prices[symbol]
	if !ok {
		return nil, false
	}
	return &pb.Quote{
		Symbol:        symbol,
		Price:         round2(p),
		ChangePercent: round2((p - m.open[symbol]) / m.open[symbol] * 100),
		TimestampMs:   time.Now().UnixMilli(),
	}, true
}

func (m *market) symbols() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var s []string
	for k := range m.prices {
		s = append(s, k)
	}
	sort.Strings(s)
	return s
}

func round2(x float64) float64 { return float64(int64(x*100+0.5)) / 100 }

// server implements pb.StockServiceServer.
type server struct {
	pb.UnimplementedStockServiceServer
	m *market
}

// GetQuote (unary): one request, one response.
func (s *server) GetQuote(ctx context.Context, req *pb.QuoteRequest) (*pb.Quote, error) {
	sym := strings.ToUpper(req.GetSymbol())
	log.Printf("[unary] GetQuote(%s)", sym)
	q, ok := s.m.quote(sym)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "unknown symbol %q (available: %s)", sym, strings.Join(s.m.symbols(), ", "))
	}
	return q, nil
}

// WatchQuotes (server streaming): one request, a stream of quotes.
func (s *server) WatchQuotes(req *pb.WatchRequest, stream pb.StockService_WatchQuotesServer) error {
	syms := req.GetSymbols()
	if len(syms) == 0 {
		syms = s.m.symbols()
	}
	for i := range syms {
		syms[i] = strings.ToUpper(syms[i])
		if _, ok := s.m.quote(syms[i]); !ok {
			return status.Errorf(codes.NotFound, "unknown symbol %q", syms[i])
		}
	}
	interval := time.Duration(req.GetIntervalMs()) * time.Millisecond
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	log.Printf("[server-stream] WatchQuotes(%v) every %v, max_updates=%d", syms, interval, req.GetMaxUpdates())

	t := time.NewTicker(interval)
	defer t.Stop()
	sent := 0
	for {
		for _, sym := range syms {
			q, _ := s.m.quote(sym)
			if err := stream.Send(q); err != nil {
				return err
			}
		}
		sent++
		if req.GetMaxUpdates() > 0 && sent >= int(req.GetMaxUpdates()) {
			log.Printf("[server-stream] WatchQuotes finished after %d updates", sent)
			return nil
		}
		select {
		case <-stream.Context().Done(): // client cancelled or disconnected
			log.Printf("[server-stream] WatchQuotes stopped by client after %d updates", sent)
			return stream.Context().Err()
		case <-t.C:
		}
	}
}

// PlaceOrders (client streaming): a stream of orders, one summary.
func (s *server) PlaceOrders(stream pb.StockService_PlaceOrdersServer) error {
	sum := &pb.OrderSummary{}
	for {
		o, err := stream.Recv()
		if err == io.EOF { // client finished sending
			log.Printf("[client-stream] PlaceOrders done: %d received, %d filled, %d rejected",
				sum.OrdersReceived, sum.OrdersFilled, sum.OrdersRejected)
			sum.TotalBought, sum.TotalSold = round2(sum.TotalBought), round2(sum.TotalSold)
			return stream.SendAndClose(sum)
		}
		if err != nil {
			return err
		}
		sum.OrdersReceived++
		sym := strings.ToUpper(o.GetSymbol())
		q, ok := s.m.quote(sym)
		switch {
		case !ok:
			sum.OrdersRejected++
			sum.RejectedReasons = append(sum.RejectedReasons, fmt.Sprintf("order %d: unknown symbol %s", sum.OrdersReceived, sym))
		case o.GetQuantity() <= 0:
			sum.OrdersRejected++
			sum.RejectedReasons = append(sum.RejectedReasons, fmt.Sprintf("order %d: quantity must be positive", sum.OrdersReceived))
		default:
			sum.OrdersFilled++
			value := q.Price * float64(o.GetQuantity())
			if o.GetSide() == pb.Side_BUY {
				sum.TotalBought += value
			} else {
				sum.TotalSold += value
			}
			log.Printf("[client-stream] order #%d: %s %d %s @ %.2f", sum.OrdersReceived, o.GetSide(), o.GetQuantity(), sym, q.Price)
			continue
		}
		log.Printf("[client-stream] order #%d rejected", sum.OrdersReceived)
	}
}

func main() {
	addr := flag.String("addr", ":50052", "gRPC listen address")
	tick := flag.Duration("tick", 200*time.Millisecond, "how often prices change")
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	m := newMarket()
	go m.run(context.Background(), *tick)

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	g := grpc.NewServer()
	pb.RegisterStockServiceServer(g, &server{m: m})
	log.Printf("stock-server listening on %s (symbols: %s)", lis.Addr(), strings.Join(m.symbols(), ", "))
	if err := g.Serve(lis); err != nil {
		log.Fatal(err)
	}
}
