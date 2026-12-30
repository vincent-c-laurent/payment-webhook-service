package webhook

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Envelope is the part every event has. Only this is needed to store an event.
type Envelope struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	Created int64  `json:"created"`
	Data    struct {
		Object json.RawMessage `json:"object"`
	} `json:"data"`
}

func ParseEnvelope(body []byte) (Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(body, &e); err != nil {
		return e, fmt.Errorf("body is not valid JSON: %w", err)
	}
	if e.ID == "" || len(e.ID) > 255 || e.Type == "" || len(e.Type) > 255 {
		return e, errors.New("event needs an id and a type")
	}
	return e, nil
}

// Change is what one event says about one payment.
// A nil Amount means that the event does not confirm a payment.
type Change struct {
	PaymentID   string
	Currency    string
	Amount      *int64 // minor units, e.g. cents
	Refunded    int64  // total refunded so far, not the last refund
	SucceededAt *time.Time
}

var ErrIgnored = errors.New("event type is not used")

var currencyRe = regexp.MustCompile(`^[a-z]{3}$`)

func ParseChange(body []byte) (Change, error) {
	e, err := ParseEnvelope(body)
	if err != nil {
		return Change{}, err
	}
	var o struct {
		ID             string `json:"id"`
		PaymentIntent  string `json:"payment_intent"`
		Currency       string `json:"currency"`
		AmountReceived int64  `json:"amount_received"`
		AmountRefunded int64  `json:"amount_refunded"`
	}
	read := func() error {
		if err := json.Unmarshal(e.Data.Object, &o); err != nil {
			return fmt.Errorf("data.object cannot be read: %w", err)
		}
		o.Currency = strings.ToLower(o.Currency)
		if !currencyRe.MatchString(o.Currency) {
			return fmt.Errorf("currency %q is not a three letter code", o.Currency)
		}
		return nil
	}
	var c Change
	switch e.Type {
	case "payment_intent.succeeded":
		if err := read(); err != nil {
			return c, err
		}
		if o.AmountReceived <= 0 {
			return c, fmt.Errorf("amount_received is %d", o.AmountReceived)
		}
		at := time.Unix(e.Created, 0).UTC()
		c = Change{PaymentID: o.ID, Currency: o.Currency, Amount: &o.AmountReceived, SucceededAt: &at}
	case "payment_intent.payment_failed":
		if err := read(); err != nil {
			return c, err
		}
		c = Change{PaymentID: o.ID, Currency: o.Currency}
	case "charge.refunded":
		if err := read(); err != nil {
			return c, err
		}
		if o.AmountRefunded <= 0 {
			return c, fmt.Errorf("amount_refunded is %d", o.AmountRefunded)
		}
		c = Change{PaymentID: o.PaymentIntent, Currency: o.Currency, Refunded: o.AmountRefunded}
	default:
		return c, ErrIgnored
	}
	if c.PaymentID == "" {
		return c, errors.New("payment id is missing")
	}
	return c, nil
}
