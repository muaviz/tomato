package apierr

import (
	"encoding/json"
	"math"
	"net/http"
	"sync"

	"github.com/danielgtaylor/huma/v2"
)

var installHumaOnce sync.Once

const (
	CodeBadRequest            = "BAD_REQUEST"
	CodeValidationError       = "VALIDATION_ERROR"
	CodeIdempotencyKeyMissing = "IDEMPOTENCY_KEY_MISSING"
	CodeInvalidCoordinates    = "INVALID_COORDINATES"
	CodeUnauthorized          = "UNAUTHORIZED"
	CodeInvalidSignature      = "INVALID_SIGNATURE"
	CodeWebhookExpired        = "WEBHOOK_TIMESTAMP_EXPIRED"
	CodeForbidden             = "FORBIDDEN"
	CodeNotFound              = "NOT_FOUND"
	CodeMethodNotAllowed      = "METHOD_NOT_ALLOWED"
	CodeConflict              = "CONFLICT"
	CodeIdempotencyConflict   = "IDEMPOTENCY_CONFLICT"
	CodeInvalidTransition     = "INVALID_TRANSITION"
	CodeOrderAlreadyAssigned  = "ORDER_ALREADY_ASSIGNED"
	CodeOfferExpired          = "OFFER_EXPIRED"
	CodeOfferNotPending       = "OFFER_NOT_PENDING"
	CodeRiderAtCapacity       = "RIDER_AT_CAPACITY"
	CodePaymentAmountMismatch = "PAYMENT_AMOUNT_MISMATCH"
	CodePayloadTooLarge       = "PAYLOAD_TOO_LARGE"
	CodeRateLimited           = "RATE_LIMITED"
	CodeInternalError         = "INTERNAL_ERROR"
)

type Detail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details []any  `json:"details,omitempty"`
}

// APIError is the single JSON error envelope returned by every endpoint.
type APIError struct {
	status int
	Body   Detail `json:"error"`
}

func (e *APIError) Error() string  { return e.Body.Message }
func (e *APIError) GetStatus() int { return e.status }

func New(status int, code, msg string, details ...any) *APIError {
	return &APIError{
		status: status,
		Body: Detail{
			Code:    code,
			Message: msg,
			Details: details,
		},
	}
}

func BadRequest(msg string) *APIError            { return New(http.StatusBadRequest, CodeBadRequest, msg) }
func IdempotencyKeyMissing() *APIError           { return New(http.StatusBadRequest, CodeIdempotencyKeyMissing, "Idempotency-Key header is required.") }
func InvalidCoordinates(msg string) *APIError    { return New(http.StatusBadRequest, CodeInvalidCoordinates, msg) }
func Unauthorized(msg string) *APIError          { return New(http.StatusUnauthorized, CodeUnauthorized, msg) }
func InvalidSignature(msg string) *APIError      { return New(http.StatusUnauthorized, CodeInvalidSignature, msg) }
func WebhookExpired(msg string) *APIError        { return New(http.StatusUnauthorized, CodeWebhookExpired, msg) }
func Forbidden(msg string) *APIError             { return New(http.StatusForbidden, CodeForbidden, msg) }
func NotFound(msg string) *APIError              { return New(http.StatusNotFound, CodeNotFound, msg) }
func Conflict(msg string) *APIError              { return New(http.StatusConflict, CodeConflict, msg) }
func IdempotencyConflict(msg string) *APIError   { return New(http.StatusConflict, CodeIdempotencyConflict, msg) }
func InvalidTransition(msg string) *APIError     { return New(http.StatusConflict, CodeInvalidTransition, msg) }
func OrderAlreadyAssigned(msg string) *APIError  { return New(http.StatusConflict, CodeOrderAlreadyAssigned, msg) }
func OfferExpired(msg string) *APIError          { return New(http.StatusConflict, CodeOfferExpired, msg) }
func OfferNotPending(msg string) *APIError       { return New(http.StatusConflict, CodeOfferNotPending, msg) }
func RiderAtCapacity(msg string) *APIError       { return New(http.StatusConflict, CodeRiderAtCapacity, msg) }
func PaymentAmountMismatch(msg string) *APIError { return New(http.StatusConflict, CodePaymentAmountMismatch, msg) }
func RateLimited(msg string) *APIError           { return New(http.StatusTooManyRequests, CodeRateLimited, msg) }
func Internal(msg string) *APIError              { return New(http.StatusInternalServerError, CodeInternalError, msg) }

// InstallHuma overrides Huma's default RFC 9457 errors with APIError globally.
// Safe to call concurrently from tests; must run before registering Huma routes.
func InstallHuma() {
	installHumaOnce.Do(func() {
		huma.NewError = func(status int, msg string, errs ...error) huma.StatusError {
			code := statusCodeToErrCode(status)
			var details []any
			for _, err := range errs {
				if err == nil {
					continue
				}
				if d, ok := err.(*huma.ErrorDetail); ok {
					details = append(details, d)
				} else {
					details = append(details, err.Error())
				}
			}
			if status >= 500 && msg == "" {
				msg = "internal server error"
			}
			return New(status, code, msg, details...)
		}
		huma.NewErrorWithContext = func(_ huma.Context, status int, msg string, errs ...error) huma.StatusError {
			return huma.NewError(status, msg, errs...)
		}
	})
}

func WriteJSON(w http.ResponseWriter, apiErr *APIError) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(apiErr.status)
	_ = json.NewEncoder(w).Encode(apiErr)
}

func ValidCoords(lat, lng float64) bool {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lng) || math.IsInf(lng, 0) {
		return false
	}
	return lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180
}

func statusCodeToErrCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return CodeBadRequest
	case http.StatusUnauthorized:
		return CodeUnauthorized
	case http.StatusForbidden:
		return CodeForbidden
	case http.StatusNotFound:
		return CodeNotFound
	case http.StatusMethodNotAllowed:
		return CodeMethodNotAllowed
	case http.StatusConflict:
		return CodeConflict
	case http.StatusUnprocessableEntity:
		return CodeValidationError
	case http.StatusTooManyRequests:
		return CodeRateLimited
	default:
		if status >= 500 {
			return CodeInternalError
		}
		return CodeBadRequest
	}
}
