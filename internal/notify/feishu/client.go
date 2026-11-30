package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"

	"github.com/dynamia-ai/kube-image-watch/internal/config"
	"github.com/dynamia-ai/kube-image-watch/internal/format"
	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/notify"
)

// Feishu Webhook v2 business error codes.
const (
	feishuCodeRateLimited     = 11232
	feishuCodeInvalidToken    = 19001
	feishuCodeSignFailed      = 19021
	feishuCodeIPForbidden     = 19022
	feishuCodeKeywordMismatch = 19024
	feishuCodeBadRequest      = 9499
)

// Client sends Card JSON 2.0 notifications to Feishu Custom Bot Webhook v2.
// Each SendChangePage call performs strictly a single HTTP attempt through the shared dual-window rate limiter.
type Client struct {
	webhookURL      string
	secret          string
	titlePrefix     string
	timezone        string
	maxSummaryPages int
	httpClient      *http.Client
	limiter         *DualWindowLimiter
	clock           model.Clock
}

// Options configures a Feishu Client.
type Options struct {
	Config     config.FeishuConfig
	Timezone   string
	Clock      model.Clock
	HTTPClient *http.Client
}

// NewClient constructs a Feishu Webhook v2 Client with shared dual-window rate limiting.
func NewClient(opts Options) *Client {
	clock := opts.Clock
	if clock == nil {
		clock = model.NewRealClock()
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: opts.Config.Timeout,
		}
	}
	webhookURL := opts.Config.ResolvedWebhookURL
	if webhookURL == "" {
		webhookURL = opts.Config.WebhookURL
	}
	secret := opts.Config.ResolvedSecret
	if secret == "" {
		secret = opts.Config.Secret
	}
	return &Client{
		webhookURL:      webhookURL,
		secret:          secret,
		titlePrefix:     opts.Config.TitlePrefix,
		timezone:        opts.Timezone,
		maxSummaryPages: opts.Config.MaxSummaryPages,
		httpClient:      httpClient,
		limiter:         NewDualWindowLimiter(clock, opts.Config.RateLimitPerSecond, opts.Config.RateLimitPerMinute),
		clock:           clock,
	}
}

// Name returns the notifier identifier.
func (*Client) Name() string {
	return "feishu"
}

// BuildChangePages splits a ChangeBatch into immutable pages <= 18 KiB.
func (c *Client) BuildChangePages(batch model.ChangeBatch, maxPages int) ([]model.ChangePage, bool, error) {
	return BuildChangePages(batch, c.titlePrefix, maxPages)
}

// SendChangePage executes a single rate-limited HTTP POST for page, regenerating timestamp and sign at send time.
func (c *Client) SendChangePage(ctx context.Context, page model.ChangePage) error {
	card := RenderChangeCard(page, c.titlePrefix)
	return c.sendCardOnce(ctx, card)
}

// SendSnapshot renders and sends summary pages through the shared rate limiter.
func (c *Client) SendSnapshot(ctx context.Context, snapshot model.ClusterSnapshot) error {
	cards, err := BuildSummaryCards(snapshot, c.timezone, c.titlePrefix, c.maxSummaryPages)
	if err != nil {
		return &notify.DeliveryError{
			Kind:    notify.DeliveryPermanentConfig,
			Message: "build summary cards failed",
			Err:     err,
		}
	}
	for _, card := range cards {
		if err := c.sendCardOnce(ctx, card); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) sendCardOnce(ctx context.Context, card CardV2) error {
	if err := c.limiter.Wait(ctx); err != nil {
		return &notify.DeliveryError{
			Kind:    notify.DeliveryRetryableDefinite,
			Message: "cancelled while waiting for rate limiter",
			Err:     err,
		}
	}

	// Regenerate timestamp and HMAC signature using current clock time on EVERY HTTP attempt.
	bodyBytes, err := MarshalEnvelopeBytes(card, c.clock.Now(), c.secret, false)
	if err != nil {
		return &notify.DeliveryError{
			Kind:    notify.DeliveryPermanentConfig,
			Message: "marshal feishu webhook payload failed",
			Err:     err,
		}
	}
	if len(bodyBytes) > MaxPayloadBytes {
		// Last-resort safeguard: ensure we never violate the 18 KiB budget on the wire.
		return &notify.DeliveryError{
			Kind:    notify.DeliveryPermanentConfig,
			Message: fmt.Sprintf("serialized payload size %d exceeds %d bytes budget", len(bodyBytes), MaxPayloadBytes),
		}
	}

	var wroteBytes atomic.Bool
	trace := &httptrace.ClientTrace{
		WroteHeaderField: func(string, []string) { wroteBytes.Store(true) },
		WroteHeaders:     func() { wroteBytes.Store(true) },
		WroteRequest:     func(httptrace.WroteRequestInfo) { wroteBytes.Store(true) },
	}
	reqCtx := httptrace.WithClientTrace(ctx, trace)

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.webhookURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return &notify.DeliveryError{
			Kind:    notify.DeliveryPermanentConfig,
			Message: "construct http request failed",
			Err:     c.sanitizeErr(err),
		}
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		safeErr := c.sanitizeErr(err)
		if !wroteBytes.Load() {
			return &notify.DeliveryError{
				Kind:    notify.DeliveryRetryableDefinite,
				Message: "connection failed before sending request bytes",
				Err:     safeErr,
			}
		}
		return &notify.DeliveryError{
			Kind:    notify.DeliveryRetryableUncertain,
			Message: "network error after request bytes were written",
			Err:     safeErr,
		}
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	respBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if resp.StatusCode == http.StatusTooManyRequests {
		return &notify.DeliveryError{
			Kind:       notify.DeliveryRetryableDefinite,
			StatusCode: resp.StatusCode,
			Message:    "http 429 too many requests",
		}
	}
	if resp.StatusCode >= 500 && resp.StatusCode <= 599 {
		return &notify.DeliveryError{
			Kind:       notify.DeliveryRetryableUncertain,
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("http %d server error (delivery uncertain)", resp.StatusCode),
		}
	}
	if resp.StatusCode >= 400 && resp.StatusCode <= 499 {
		return &notify.DeliveryError{
			Kind:       notify.DeliveryPermanentConfig,
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("http %d client error: %s", resp.StatusCode, c.sanitizeStr(string(bytes.TrimSpace(respBytes)))),
		}
	}
	if readErr != nil {
		return &notify.DeliveryError{
			Kind:       notify.DeliveryRetryableUncertain,
			StatusCode: resp.StatusCode,
			Message:    "failed reading feishu response body",
			Err:        c.sanitizeErr(readErr),
		}
	}

	return c.classifyFeishuResponse(resp.StatusCode, respBytes)
}

func (c *Client) sanitizeErr(err error) error {
	return format.SanitizeError(err, c.secret, c.webhookURL)
}

func (c *Client) sanitizeStr(s string) string {
	return format.SanitizeText(s, c.secret, c.webhookURL)
}

type feishuAPIResponse struct {
	Code          *int   `json:"code"`
	Msg           string `json:"msg"`
	StatusCode    *int   `json:"StatusCode"`
	StatusMessage string `json:"StatusMessage"`
}

func (c *Client) classifyFeishuResponse(httpStatus int, raw []byte) error {
	var parsed feishuAPIResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return &notify.DeliveryError{
			Kind:       notify.DeliveryRetryableUncertain,
			StatusCode: httpStatus,
			Message:    "malformed feishu response json",
			Err:        c.sanitizeErr(err),
		}
	}

	var bizCode int
	var bizMsg string
	switch {
	case parsed.Code != nil:
		bizCode = *parsed.Code
		bizMsg = c.sanitizeStr(parsed.Msg)
	case parsed.StatusCode != nil:
		bizCode = *parsed.StatusCode
		bizMsg = c.sanitizeStr(parsed.StatusMessage)
	default:
		return &notify.DeliveryError{
			Kind:       notify.DeliveryRetryableUncertain,
			StatusCode: httpStatus,
			Message:    "feishu response missing code/StatusCode field",
			Err:        errors.New(c.sanitizeStr(string(bytes.TrimSpace(raw)))),
		}
	}

	if bizCode == 0 {
		return nil
	}
	if bizCode == feishuCodeRateLimited {
		return &notify.DeliveryError{
			Kind:       notify.DeliveryRetryableDefinite,
			StatusCode: httpStatus,
			RemoteCode: bizCode,
			Message:    fmt.Sprintf("feishu rate limited: %s", bizMsg),
		}
	}
	switch bizCode {
	case feishuCodeInvalidToken, feishuCodeSignFailed, feishuCodeIPForbidden, feishuCodeKeywordMismatch, feishuCodeBadRequest:
		return &notify.DeliveryError{
			Kind:       notify.DeliveryPermanentConfig,
			StatusCode: httpStatus,
			RemoteCode: bizCode,
			Message:    fmt.Sprintf("feishu permanent rejection: %s", bizMsg),
		}
	default:
		if bizCode >= 19000 && bizCode < 20000 {
			return &notify.DeliveryError{
				Kind:       notify.DeliveryPermanentConfig,
				StatusCode: httpStatus,
				RemoteCode: bizCode,
				Message:    fmt.Sprintf("feishu configuration error: %s", bizMsg),
			}
		}
		return &notify.DeliveryError{
			Kind:       notify.DeliveryRetryableDefinite,
			StatusCode: httpStatus,
			RemoteCode: bizCode,
			Message:    fmt.Sprintf("feishu rejected request: %s", bizMsg),
		}
	}
}
