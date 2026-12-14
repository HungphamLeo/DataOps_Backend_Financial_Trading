// Package websocket — Binance WebSocket Producer, CORE của T2 Stream Ingestion.
// Pattern: goroutine per trading pair, auto-reconnect on disconnect.
//
// # ST15 — Push vs Pull và Backpressure (trạng thái HIỆN TẠI của code)
//
// Binance WebSocket là kiến trúc PUSH: sàn đẩy message với tốc độ của sàn, consumer
// không thể yêu cầu "chậm lại". Kafka consumer thì ngược lại là PULL (tự kiểm soát tốc độ).
// Producer này nằm giữa hai mô hình, nên phải tự xử lý chênh lệch tốc độ.
//
// Luồng hiện tại là đồng bộ, không có buffer trung gian:
//
//	conn.ReadMessage() → handleMessage() → producer.PublishTrade() (SyncProducer, chờ ack)
//
// Hệ quả: nếu Kafka chậm (ISR thu hẹp, leader election, acks=all chờ replica), PublishTrade
// block → vòng đọc socket dừng → TCP receive buffer đầy → Binance thấy client chậm và có
// thể ngắt kết nối. Đây là backpressure ngầm qua TCP, không có load shedding có kiểm soát.
// Ví dụ production: Flash Crash làm tick rate tăng ~10x, đúng lúc broker bận → socket bị
// drop → mất luôn dữ liệu của chính thời điểm biến động mạnh nhất.
//
// TODO(ST15): tách đọc và ghi bằng bounded channel / ring buffer:
//   - Reader goroutine chỉ đọc socket và đẩy vào channel có dung lượng cố định.
//   - Writer goroutine đọc channel và publish lên Kafka.
//   - Khi channel đầy: drop-oldest (giữ tick mới nhất, phù hợp dữ liệu giá) hoặc drop-newest,
//     kèm counter metric để cảnh báo. Không dùng unbounded queue vì sẽ OOM khi Flash Crash.
//
// # ST14 — Data Contract và Zero-Trust với dữ liệu Upstream (CHƯA triển khai)
//
// Sàn là một bên ngoài tổ chức (Organizational Byzantine Fault): không có gì đảm bảo payload
// luôn đúng. Hiện tại handleMessage bỏ qua lỗi của strconv.ParseFloat (gán _), nên giá trị
// hỏng sẽ thành price=0 / size=0 và được publish như dữ liệu hợp lệ → làm lệch VWAP và
// volume bars ở downstream mà không có cảnh báo.
//
// TODO(ST14): validate trước khi publish, event sai đi vào DLQ thay vì Kafka topic chính:
//   - price > 0, size > 0, side thuộc {buy, sell}.
//   - |TradeTime - now| nằm trong ngưỡng drift cho phép (chặn timestamp tương lai / quá cũ).
//   - trade_id không giảm đột ngột trong cùng symbol (phát hiện replay / out-of-order).
//
// # ST10 — Schema Contract
//
// TradeEvent / OrderBookEvent (pkg/producer/types.go) là hợp đồng với downstream (Spark,
// InfluxDB). Thêm hoặc đổi field phải tuân thủ BACKWARD compatibility của Schema Registry
// (xem schema_registry.go). Struct Binance* trong file này chỉ là schema của upstream sàn,
// không được để lọt ra ngoài package.
package websocket

import (
	"context"
	"dataops-stream-producer/constants"
	"dataops-stream-producer/pkg/configuration"
	"dataops-stream-producer/pkg/contracts"
	"dataops-stream-producer/pkg/producer"
	"dataops-stream-producer/redis"
	"dataops-stream-producer/utils"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var tradeTimingLogsEnabled = os.Getenv("TRADE_TIMING_LOGS") == "true"

// BinanceProducer quản lý tất cả WebSocket connections đến Binance
// 1 goroutine per trading pair
type BinanceProducer struct {
	cfg      *configuration.Config
	producer producer.Producer
	redis    redis.Service
	contract *contracts.Config
	wg       sync.WaitGroup
}

func NewBinanceProducer(cfg *configuration.Config, prod producer.Producer, redis redis.Service) *BinanceProducer {
	contract, err := contracts.LoadConfig(
		"config/data_contracts.yaml",
	)
	if err != nil {
		panic(fmt.Sprintf("ST14 contract configuration error: %v", err))
	}
	return &BinanceProducer{
		cfg:      cfg,
		producer: prod,
		redis:    redis,
		contract: contract,
	}
}

// Start khởi động goroutine per trading pair.
//
// Mỗi symbol có một connection WebSocket riêng (1 goroutine / 1 connection) để lỗi của một
// symbol không kéo theo symbol khác. Trade-off: số connection tăng tuyến tính theo số symbol;
// Binance giới hạn số stream trên mỗi connection và số connection mới theo IP, nên danh sách
// symbol lớn cần chuyển sang combined stream nhiều symbol/connection (connection multiplexing).
// Start block cho đến khi mọi goroutine thoát (ctx bị huỷ).
func (p *BinanceProducer) Start(ctx context.Context) error {
	fmt.Printf("%s [BinanceProducer] Starting for symbols: %v\n", utils.GetTimeNow(), p.cfg.Binance.Symbols)

	for _, symbol := range p.cfg.Binance.Symbols {
		p.wg.Add(1)
		go func(sym string) {
			defer p.wg.Done()
			p.runPair(ctx, sym)
		}(symbol)
	}

	p.wg.Wait()
	return nil
}

// runPair chạy WebSocket stream cho 1 trading pair
// Tự động reconnect khi mất kết nối
//
// Reconnect dùng độ trễ CỐ ĐỊNH 5s, không có jitter. Nếu Binance ngắt đồng loạt (bảo trì,
// mất mạng), tất cả goroutine kết nối lại cùng một thời điểm → Thundering Herd, dễ dính
// HTTP 429 / ban IP. Hướng cải thiện (ST16): exponential backoff có jitter, ví dụ
// delay = rand(0, min(cap, base*2^attempt)) ("full jitter"), và reset attempt khi kết nối ổn định.
func (p *BinanceProducer) runPair(ctx context.Context, symbol string) {
	for {
		select {
		case <-ctx.Done():
			fmt.Printf("%s [BinanceProducer] [%s] stopped\n", utils.GetTimeNow(), symbol)
			return
		default:
			if err := p.connectAndStream(ctx, symbol); err != nil {
				log.Printf("[BinanceProducer] [%s] error: %s — reconnect in 5s", symbol, err.Error())
				select {
				case <-ctx.Done():
					return
				case <-time.After(5 * time.Second):
				}
			}
		}
	}
}

// connectAndStream mở WebSocket và stream data → Kafka
// Binance combined stream: wss://stream.binance.com:9443/stream?streams=btcusdt@trade/btcusdt@depth5
func (p *BinanceProducer) connectAndStream(ctx context.Context, symbol string) error {
	symLower := strings.ToLower(symbol)
	// Combined stream: trade + depth5 (top 5 levels)
	streamPath := fmt.Sprintf("/stream?streams=%s@trade/%s@depth5", symLower, symLower)
	wsURL := p.cfg.Binance.WSURL + streamPath

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial error: %w", err)
	}
	defer conn.Close()

	// Binance gửi Ping frame mỗi ~3 phút và yêu cầu Pong trong vòng 10 phút.
	// Gorilla WebSocket KHÔNG tự trả Pong — phải set PingHandler tường minh.
	// Thiếu handler này dẫn đến close 1008 (policy violation: Pong timeout).
	conn.SetPingHandler(func(data string) error {
		// Phải set WriteDeadline trước khi ghi để tránh block vô hạn
		if err := conn.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}
		return conn.WriteMessage(websocket.PongMessage, []byte(data))
	})

	// ReadDeadline reset sau mỗi message để phát hiện kết nối chết.
	// 5 phút > interval Ping của Binance (3 phút) → không false-positive.
	const readDeadline = 5 * time.Minute

	fmt.Printf("%s [BinanceProducer] [%s] connected to Binance WebSocket\n", utils.GetTimeNow(), symbol)

	// Read loop
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
			if err := conn.SetReadDeadline(time.Now().Add(readDeadline)); err != nil {
				return fmt.Errorf("set read deadline: %w", err)
			}
			readStartedAt := time.Now()
			_, msgBytes, err := conn.ReadMessage()
			if err != nil {
				return fmt.Errorf("read error: %w", err)
			}
			receivedAt := time.Now()
			p.handleMessage(symbol, msgBytes, receivedAt, receivedAt.Sub(readStartedAt))
		}
	}
}

// handleMessage parse message và route đến đúng Kafka topic thông qua Producer với DLQ + Retry.
//
// Lỗi unmarshal envelope bị bỏ qua im lặng (return) — chấp nhận được với message không thuộc
// combined stream, nhưng nên đếm bằng metric để phát hiện Binance đổi format (schema drift).
// Lỗi PublishTrade/PublishOrderBook chỉ được log; việc retry và DLQ do Producer đảm nhiệm
// (xem dlq.go), nên ở đây không retry thêm để tránh nhân đôi message.
//
// RANH GIỚI LAYER: Producer chỉ làm 1 việc — forward raw event lên Kafka.
// Aggregation (VWAP, buyVol/sellVol accumulation) là trách nhiệm của dataops_processing (Spark).
// Redis ticker chỉ lưu snapshot thuần — không tích lũy state liên message.
func (p *BinanceProducer) handleMessage(
	symbol string,
	raw []byte,
	receivedAt time.Time,
	websocketReadWait time.Duration,
) {
	var envelope BinanceCombinedStreamMsg
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return
	}

	// Cache timestamp monitor (latency tracking) — TTL 60s
	monitorKey := fmt.Sprintf("binance_%s_%s", strings.ToLower(symbol), envelope.Stream)
	p.redis.Set(monitorKey, map[string]interface{}{
		"ts": time.Now().UnixMilli(),
	}, 60*time.Second)

	ctx := context.Background()

	switch {
	case strings.HasSuffix(envelope.Stream, "@trade"):
		var rawTrade BinanceRawTrade
		if err := json.Unmarshal(envelope.Data, &rawTrade); err != nil {
			log.Printf("[BinanceProducer] [%s] unmarshal trade error: %v", symbol, err)
			_ = p.producer.PublishContractViolation(
				ctx,
				constants.TopicBinanceTradeTicks,
				symbol,
				raw,
				string(contracts.ViolationMalformedNumeric),
			)
			return
		}

		price, priceErr := strconv.ParseFloat(rawTrade.Price, 64)
		if priceErr != nil {
			_ = p.producer.PublishContractViolation(
				ctx,
				constants.TopicBinanceTradeTicks,
				symbol,
				raw,
				string(contracts.ViolationMalformedNumeric),
			)
			return
		}

		size, quantityErr := strconv.ParseFloat(rawTrade.Quantity, 64)
		if quantityErr != nil {
			_ = p.producer.PublishContractViolation(
				ctx,
				constants.TopicBinanceTradeTicks,
				symbol,
				raw,
				string(contracts.ViolationMalformedNumeric),
			)
			return
		}
		side := "buy"
		if rawTrade.IsBuyerMaker {
			side = "sell" // Buyer is maker => Seller is taker (aggressive)
		}
		validationStartedAt := time.Now()
		violations := p.contract.ValidateTrade(
			price,
			size,
			side,
			rawTrade.TradeTime,
		)
		validationDuration := time.Since(validationStartedAt)
		if len(violations) > 0 {
			log.Printf("[BinanceProducer] [%s] trade validation violations: %v", symbol, violations)
			for _, violation := range violations {
				if violation == contracts.ViolationClockDrift {
					nowMs := time.Now().UnixMilli()
					receivedAtMs := receivedAt.UnixMilli()
					driftMs := nowMs - rawTrade.TradeTime
					absDriftMs := driftMs
					if absDriftMs < 0 {
						absDriftMs = -absDriftMs
					}

					ingestionEventDelayMs := nowMs - rawTrade.EventTime
					receivedEventDelayMs := receivedAtMs - rawTrade.EventTime
					ingestionReceivedDelayMs := nowMs - receivedAtMs
					eventTradeDelayMs := rawTrade.EventTime - rawTrade.TradeTime
					maxAllowedMs := p.contract.Trade.MaxClockDriftSeconds * 1000
					log.Printf(
						"[BinanceProducer] [%s] timestamp_clock_drift trade_id=%d trade_time_ms=%d event_time_ms=%d received_at_ms=%d ingestion_now_ms=%d received_minus_event_ms=%d ingestion_minus_received_ms=%d ingestion_minus_event_ms=%d event_minus_trade_ms=%d signed_trade_drift_ms=%d abs_trade_drift_ms=%d max_allowed_ms=%d websocket_read_wait_ms=%d read_to_validate_ms=%d validate_duration_ms=%d",
						symbol, rawTrade.TradeID, rawTrade.TradeTime, rawTrade.EventTime,
						receivedAtMs, nowMs, receivedEventDelayMs, ingestionReceivedDelayMs,
						ingestionEventDelayMs, eventTradeDelayMs, driftMs, absDriftMs, maxAllowedMs,
						websocketReadWait.Milliseconds(), time.Since(receivedAt).Milliseconds(),
						validationDuration.Milliseconds(),
					)
					break
				}
			}
			for _, violation := range violations {
				dlqPublishStartedAt := time.Now()
				readToDLQStartMs := time.Since(receivedAt).Milliseconds()
				publishErr := p.producer.PublishContractViolation(
					ctx,
					constants.TopicBinanceTradeTicks,
					symbol,
					raw,
					string(violation),
				)
				if violation == contracts.ViolationClockDrift {
					log.Printf(
						"[BinanceProducer] [%s] timestamp_clock_drift_dlq trade_id=%d websocket_read_wait_ms=%d read_to_dlq_start_ms=%d publish_duration_ms=%d read_to_dlq_complete_ms=%d publish_error=%v",
						symbol, rawTrade.TradeID, websocketReadWait.Milliseconds(), readToDLQStartMs,
						time.Since(dlqPublishStartedAt).Milliseconds(), time.Since(receivedAt).Milliseconds(),
						publishErr,
					)
				}
			}
			return
		}

		// Cache latest trade tick — snapshot thuần cho real-time dashboard / API query nhanh.
		// Key: binance_{SYMBOL}_ticker, TTL 10s (refresh mỗi trade).
		// KHÔNG tích lũy buyVol/sellVol — aggregation thuộc về dataops_processing (Spark VWAP job).
		symLower := strings.ToLower(symbol)
		tickerKey := fmt.Sprintf("binance_%s_ticker", symLower)
		p.redis.Set(tickerKey, map[string]interface{}{
			"symbol":   symbol,
			"price":    price,
			"size":     size,
			"side":     side,
			"trade_id": rawTrade.TradeID,
			"ts":       rawTrade.TradeTime,
		}, 10*time.Second)

		tradeEvent := producer.TradeEvent{
			InstID:     symbol,
			TradeID:    strconv.FormatInt(rawTrade.TradeID, 10),
			Price:      price,
			Size:       size,
			Side:       side,
			TsMs:       rawTrade.TradeTime,
			ProducedMs: time.Now().UnixMilli(),
			InstType:   "SPOT",
		}
		producer.ApplyTradeIdempotencyKey(&tradeEvent, "binance")
		publishStartedAt := time.Now()
		readToPublishStartMs := time.Since(receivedAt).Milliseconds()
		publishErr := p.producer.PublishTrade(ctx, symbol, tradeEvent)
		publishDuration := time.Since(publishStartedAt)
		if publishErr != nil {
			log.Printf("[BinanceProducer] [%s] publish trade error: %v", symbol, publishErr)
		}
		if tradeTimingLogsEnabled {
			log.Printf(
				"[TradeTiming] stage=websocket_trade symbol=%s trade_id=%d event_age_at_read_ms=%d websocket_read_wait_ms=%d read_to_publish_start_ms=%d publish_call_ms=%d read_to_publish_complete_ms=%d error=%v",
				symbol,
				rawTrade.TradeID,
				receivedAt.UnixMilli()-rawTrade.TradeTime,
				websocketReadWait.Milliseconds(),
				readToPublishStartMs,
				publishDuration.Milliseconds(),
				time.Since(receivedAt).Milliseconds(),
				publishErr,
			)
		}

	case strings.Contains(envelope.Stream, "@depth"):
		var rawDepth BinanceRawDepth
		if err := json.Unmarshal(envelope.Data, &rawDepth); err != nil {
			log.Printf(
				"[ST14] [%s] unmarshal depth error: %v",
				symbol,
				err,
			)
			_ = p.producer.PublishContractViolation(
				ctx,
				constants.TopicBinanceOrderBookSnapshot,
				symbol,
				raw,
				string(contracts.ViolationMalformedNumeric),
			)
			return
		}

		bids := make([]producer.PriceLevel, 0, len(rawDepth.Bids))
		bidPairs := make([]contracts.PricePair, 0, len(rawDepth.Bids))

		for _, bid := range rawDepth.Bids {
			if len(bid) < 2 {
				_ = p.producer.PublishContractViolation(
					ctx,
					constants.TopicBinanceOrderBookSnapshot,
					symbol,
					raw,
					string(contracts.ViolationInvalidOrderBook),
				)
				return
			}

			price, priceErr := strconv.ParseFloat(bid[0], 64)
			quantity, quantityErr := strconv.ParseFloat(bid[1], 64)
			if priceErr != nil || quantityErr != nil {
				_ = p.producer.PublishContractViolation(
					ctx,
					constants.TopicBinanceOrderBookSnapshot,
					symbol,
					raw,
					string(contracts.ViolationMalformedNumeric),
				)
				return
			}

			bids = append(bids, producer.PriceLevel{
				Price:    price,
				Quantity: quantity,
			})
			bidPairs = append(bidPairs, contracts.PricePair{
				Price:    price,
				Quantity: quantity,
			})
		}

		asks := make([]producer.PriceLevel, 0, len(rawDepth.Asks))
		askPairs := make([]contracts.PricePair, 0, len(rawDepth.Asks))

		for _, ask := range rawDepth.Asks {
			if len(ask) < 2 {
				_ = p.producer.PublishContractViolation(
					ctx,
					constants.TopicBinanceOrderBookSnapshot,
					symbol,
					raw,
					string(contracts.ViolationInvalidOrderBook),
				)
				return
			}

			price, priceErr := strconv.ParseFloat(ask[0], 64)
			quantity, quantityErr := strconv.ParseFloat(ask[1], 64)
			if priceErr != nil || quantityErr != nil {
				_ = p.producer.PublishContractViolation(
					ctx,
					constants.TopicBinanceOrderBookSnapshot,
					symbol,
					raw,
					string(contracts.ViolationMalformedNumeric),
				)
				return
			}

			asks = append(asks, producer.PriceLevel{
				Price:    price,
				Quantity: quantity,
			})
			askPairs = append(askPairs, contracts.PricePair{
				Price:    price,
				Quantity: quantity,
			})
		}

		violations := p.contract.ValidateOrderBook(bidPairs, askPairs)
		if len(violations) > 0 {
			for _, violation := range violations {
				_ = p.producer.PublishContractViolation(
					ctx,
					constants.TopicBinanceOrderBookSnapshot,
					symbol,
					raw,
					string(violation),
				)
			}
			return
		}

		checksum := int32(rawDepth.LastUpdateID)
		obEvent := producer.OrderBookEvent{
			InstID:     symbol,
			TsMs:       time.Now().UnixMilli(),
			ProducedMs: time.Now().UnixMilli(),
			Bids:       bids,
			Asks:       asks,
			Checksum:   &checksum,
		}

		if err := p.producer.PublishOrderBook(ctx, symbol, obEvent); err != nil {
			log.Printf(
				"[BinanceProducer] [%s] publish orderbook error: %v",
				symbol,
				err,
			)
		}
	}
}

// BinanceCombinedStreamMsg là wrapper của combined stream message từ Binance
type BinanceCombinedStreamMsg struct {
	Stream string          `json:"stream"`
	Data   json.RawMessage `json:"data"`
}

type BinanceRawTrade struct {
	EventType     string `json:"e"`
	EventTime     int64  `json:"E"`
	Symbol        string `json:"s"`
	TradeID       int64  `json:"t"`
	Price         string `json:"p"`
	Quantity      string `json:"q"`
	BuyerOrderID  int64  `json:"b"`
	SellerOrderID int64  `json:"a"`
	TradeTime     int64  `json:"T"`
	IsBuyerMaker  bool   `json:"m"`
}

type BinanceRawDepth struct {
	LastUpdateID int64      `json:"lastUpdateId"`
	Bids         [][]string `json:"bids"`
	Asks         [][]string `json:"asks"`
}
