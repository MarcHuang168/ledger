package main

import (
	"encoding/json"
	"math"
	"math/rand/v2"
)

// A profile decides what each operation of the workload is.
//
//	uniform      Two-party transfers between accounts picked at random with
//	             equal probability. Simple and easy to reason about; useful
//	             for isolating one variable (lock contention, connection
//	             count). Not how real traffic looks.
//
//	marketplace  A payments platform. Customers pay merchants and the platform
//	             takes a fee, so a payment is one transaction with three
//	             entries. A few merchants receive most of the payments. Mixed
//	             in are top-ups, customer-to-customer transfers, refunds, and
//	             read requests (balances and statements).
//
// The marketplace numbers below are modelling assumptions, not measurements
// of any real platform. They are written out here so a reader can judge them.
const (
	profileUniform     = "uniform"
	profileMarketplace = "marketplace"

	// Operation mix of the marketplace profile.
	shareRefund = 0.03
	shareTopUp  = 0.08
	shareP2P    = 0.07
	// the remaining 0.82 are payments

	// Popularity skew. YCSB's default Zipfian constant is 0.99: roughly 10% of
	// the items receive 85% of the requests. Merchants use it as is. Customer
	// activity is assumed to be much flatter.
	merchantSkew = 0.99
	customerSkew = 0.50

	// Payment amounts are log-normal: most are small, a few are large.
	medianAmount = 2_500   // cents
	minAmount    = 100     // cents
	maxAmount    = 200_000 // cents
	topUpFactor  = 20      // a top-up is this many times a typical payment

	// Platform fee: 2.9% + 30 cents, rounded down.
	feePerMille = 29
	feeFixed    = 30

	// overdraftAmount is more than any account can hold in a run.
	overdraftAmount = int64(1) << 50
)

type opKind int

const (
	kindTransfer opKind = iota
	kindPayment
	kindTopUp
	kindP2P
	kindRefund
	kindCount
)

var kindNames = [kindCount]string{"transfers", "payments", "top_ups", "customer_to_customer", "refunds"}

// delta is one expected balance change: account index and signed amount.
type delta struct {
	account int
	amount  int64
}

// operation is one logical write request, ready to send.
type operation struct {
	kind opKind
	path string
	body []byte
	// altered is a different request for the same idempotency key. Sending it
	// must be refused. nil when the operation is not used as a reuse probe.
	altered []byte
	// deltas is what the operation does to the model if the server answers 201.
	deltas []delta
	// mustFail marks an overdraft probe: 201 would be a bug.
	mustFail bool
}

// paid is a successful payment kept by a worker so it can be refunded later.
type paid struct {
	txnID  string
	deltas []delta
}

// workerState is the per-worker memory of the marketplace profile.
type workerState struct {
	recent []paid
}

const maxRecent = 256

func (ws *workerState) remember(p paid, rng *rand.Rand) {
	if len(ws.recent) < maxRecent {
		ws.recent = append(ws.recent, p)
		return
	}
	ws.recent[rng.IntN(maxRecent)] = p
}

func (ws *workerState) take(rng *rand.Rand) paid {
	i := rng.IntN(len(ws.recent))
	p := ws.recent[i]
	ws.recent[i] = ws.recent[len(ws.recent)-1]
	ws.recent = ws.recent[:len(ws.recent)-1]
	return p
}

type postEntry struct {
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
}

type postRequest struct {
	Description string      `json:"description"`
	Entries     []postEntry `json:"entries"`
}

type reverseRequest struct {
	Description string `json:"description"`
}

// generate builds the operation for one idempotency key. The key is also
// written into the transaction description, which lets the verifier find
// duplicates without trusting the idempotency table.
func (w *workload) generate(rng *rand.Rand, ws *workerState, key string) operation {
	d := w.data

	if rng.Float64() < w.cfg.Overdraft {
		from := rng.IntN(d.customers)
		to := (from + 1 + rng.IntN(d.customers-1)) % d.customers
		op := w.transferOp(kindTransfer, d.id(from), d.id(to), overdraftAmount, key)
		op.mustFail = true
		return op
	}

	if w.cfg.Profile == profileUniform {
		// A share of the traffic goes back and forth between accounts 0 and
		// 1: a constant stream of A->B racing B->A on the same two rows.
		var from, to int
		if rng.Float64() < w.cfg.HotFraction {
			from, to = 0, 1
			if rng.IntN(2) == 0 {
				from, to = 1, 0
			}
		} else {
			from = rng.IntN(d.customers)
			to = (from + 1 + rng.IntN(d.customers-1)) % d.customers
		}
		amount := 1 + rng.Int64N(w.cfg.MaxAmount)
		op := w.transferOp(kindTransfer, d.id(from), d.id(to), amount, key)
		op.deltas = []delta{{from, -amount}, {to, amount}}
		return op
	}

	// Marketplace.
	roll := rng.Float64()
	switch {
	case roll < shareRefund && len(ws.recent) > 0:
		payment := ws.take(rng)
		refund := make([]delta, len(payment.deltas))
		for i, dl := range payment.deltas {
			refund[i] = delta{dl.account, -dl.amount}
		}
		body, _ := json.Marshal(reverseRequest{Description: key})
		altered, _ := json.Marshal(reverseRequest{Description: key + " (altered)"})
		return operation{
			kind:    kindRefund,
			path:    "/transactions/" + payment.txnID + "/reverse",
			body:    body,
			altered: altered,
			deltas:  refund,
		}

	case roll < shareRefund+shareTopUp:
		customer := w.customerZipf.next(rng)
		amount := topUpFactor * randomAmount(rng)
		op := w.transferOp(kindTopUp, d.worldID(), d.id(customer), amount, key)
		op.deltas = []delta{{customer, amount}} // the funding account is not modelled
		return op

	case roll < shareRefund+shareTopUp+shareP2P:
		from := w.customerZipf.next(rng)
		to := w.customerZipf.next(rng)
		for to == from {
			to = rng.IntN(d.customers)
		}
		amount := randomAmount(rng)
		op := w.transferOp(kindP2P, d.id(from), d.id(to), amount, key)
		op.deltas = []delta{{from, -amount}, {to, amount}}
		return op

	default:
		customer := w.customerZipf.next(rng)
		merchant := d.merchant(w.merchantZipf.next(rng))
		amount := randomAmount(rng)
		return w.paymentOp(customer, merchant, amount, key)
	}
}

func (w *workload) transferOp(kind opKind, from, to string, amount int64, key string) operation {
	req := transferRequest{FromAccountID: from, ToAccountID: to, Amount: amount, Currency: "USD", Description: key}
	body, _ := json.Marshal(req)
	req.Amount++
	altered, _ := json.Marshal(req)
	return operation{kind: kind, path: "/transfers", body: body, altered: altered}
}

// paymentOp is a customer paying a merchant, with the platform fee split off
// in the same transaction.
func (w *workload) paymentOp(customer, merchant int, amount int64, key string) operation {
	d := w.data
	fee := amount*feePerMille/1000 + feeFixed
	feeAccount := d.feeFor(customer)
	build := func(amount int64) []byte {
		body, _ := json.Marshal(postRequest{
			Description: key,
			Entries: []postEntry{
				{AccountID: d.id(customer), Amount: -amount},
				{AccountID: d.id(merchant), Amount: amount - fee},
				{AccountID: d.id(feeAccount), Amount: fee},
			},
		})
		return body
	}
	return operation{
		kind:    kindPayment,
		path:    "/transactions",
		body:    build(amount),
		altered: build(amount + 1),
		deltas:  []delta{{customer, -amount}, {merchant, amount - fee}, {feeAccount, fee}},
	}
}

// randomAmount draws a log-normal amount in cents.
func randomAmount(rng *rand.Rand) int64 {
	amount := int64(math.Exp(math.Log(medianAmount) + rng.NormFloat64()))
	return min(max(amount, minAmount), maxAmount)
}

// zipf draws ranks in [0, n) so that low ranks are far more likely than high
// ones. It is the generator YCSB uses (Gray et al., "Quickly Generating
// Billion-Record Synthetic Databases"), which supports skew constants below
// 1; the standard library's rand.Zipf does not.
type zipf struct {
	n, theta, alpha, zetan, eta float64
}

func newZipf(n int, theta float64) *zipf {
	z := &zipf{n: float64(n), theta: theta}
	for i := 1; i <= n; i++ {
		z.zetan += 1 / math.Pow(float64(i), theta)
	}
	zeta2 := 1 + 1/math.Pow(2, theta)
	z.alpha = 1 / (1 - theta)
	z.eta = (1 - math.Pow(2/z.n, 1-theta)) / (1 - zeta2/z.zetan)
	return z
}

func (z *zipf) next(rng *rand.Rand) int {
	u := rng.Float64()
	uz := u * z.zetan
	if uz < 1 {
		return 0
	}
	if uz < 1+math.Pow(0.5, z.theta) {
		return 1
	}
	rank := int(z.n * math.Pow(z.eta*u-z.eta+1, z.alpha))
	return min(rank, int(z.n)-1)
}
