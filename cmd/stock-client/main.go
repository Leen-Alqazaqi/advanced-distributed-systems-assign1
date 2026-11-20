// stock-client: command-line client for the stock-server (Part 2).
//
//	stock-client quote AAPL
//	stock-client watch -n 5 AAPL TSLA
//	stock-client orders
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "ads-a1/proto/stockpb"
)

func main() {
	addr := flag.String("addr", "localhost:50052", "stock-server address")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: stock-client [-addr host:port] quote SYMBOL | watch [-n N] [-every ms] SYMBOL... | orders")
	}
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if flag.NArg() < 1 {
		flag.Usage()
		os.Exit(2)
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	c := pb.NewStockServiceClient(conn)

	switch flag.Arg(0) {
	case "quote":
		quote(c, flag.Args()[1:])
	case "watch":
		watch(c, flag.Args()[1:])
	case "orders":
		orders(c)
	default:
		flag.Usage()
		os.Exit(2)
	}
}

// Unary call.
func quote(c pb.StockServiceClient, args []string) {
	if len(args) != 1 {
		log.Fatal("usage: quote SYMBOL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second) // deadline
	defer cancel()
	q, err := c.GetQuote(ctx, &pb.QuoteRequest{Symbol: args[0]})
	if err != nil {
		log.Fatalf("GetQuote failed: %v", err)
	}
	log.Printf("GetQuote -> %s  price=%.2f  change=%+.2f%%", q.Symbol, q.Price, q.ChangePercent)
}

// Server-streaming call: read quotes until the server ends the stream.
func watch(c pb.StockServiceClient, args []string) {
	fs := flag.NewFlagSet("watch", flag.ExitOnError)
	n := fs.Int("n", 5, "number of updates (0 = until Ctrl+C)")
	every := fs.Int("every", 500, "interval in ms")
	fs.Parse(args)

	stream, err := c.WatchQuotes(context.Background(), &pb.WatchRequest{
		Symbols: fs.Args(), IntervalMs: int32(*every), MaxUpdates: int32(*n),
	})
	if err != nil {
		log.Fatal(err)
	}
	count := 0
	for {
		q, err := stream.Recv()
		if err == io.EOF {
			log.Printf("stream closed by server after %d messages", count)
			return
		}
		if err != nil {
			log.Fatalf("stream error: %v", err)
		}
		count++
		log.Printf("stream msg %2d: %-5s %8.2f  (%+.2f%%)", count, q.Symbol, q.Price, q.ChangePercent)
	}
}

// Client-streaming call: send several orders, then receive one summary.
func orders(c pb.StockServiceClient) {
	stream, err := c.PlaceOrders(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	list := []*pb.Order{
		{Symbol: "AAPL", Side: pb.Side_BUY, Quantity: 10},
		{Symbol: "TSLA", Side: pb.Side_BUY, Quantity: 5},
		{Symbol: "NVDA", Side: pb.Side_SELL, Quantity: 20},
		{Symbol: "XYZ", Side: pb.Side_BUY, Quantity: 1},   // unknown symbol -> rejected
		{Symbol: "MSFT", Side: pb.Side_SELL, Quantity: 0}, // bad quantity -> rejected
		{Symbol: "GOOG", Side: pb.Side_BUY, Quantity: 8},
	}
	for i, o := range list {
		if err := stream.Send(o); err != nil {
			log.Fatal(err)
		}
		log.Printf("sent order %d: %s %d %s", i+1, o.Side, o.Quantity, o.Symbol)
		time.Sleep(150 * time.Millisecond)
	}
	sum, err := stream.CloseAndRecv()
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("summary: received=%d filled=%d rejected=%d bought=%.2f sold=%.2f",
		sum.OrdersReceived, sum.OrdersFilled, sum.OrdersRejected, sum.TotalBought, sum.TotalSold)
	for _, r := range sum.RejectedReasons {
		log.Printf("  rejected: %s", r)
	}
}
