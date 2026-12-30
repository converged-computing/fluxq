package hold

import (
	"fmt"
	"sync"
)

// Ledger is what users may spend. The control plane tells a Hold what each
// user has left, charges a job when it is placed and gives the charge back
// when a site hands the job back.
type Ledger interface {
	// Remaining is what the user may still spend. known is false for a user
	// with no allowance, who is not limited.
	Remaining(user string) (amount float64, known bool)
	// Charge takes amount from the user for the job. It fails, and takes
	// nothing, when the user has an allowance and it does not cover the
	// amount. Charging a job again replaces its earlier charge.
	Charge(user, job string, amount float64) error
	// Refund gives back what the job was charged. A job never charged is
	// left alone.
	Refund(job string)
	// Charged is what the job has been charged.
	Charged(job string) float64
}

// Allowances is a Ledger kept in memory: an allowance for each user and what
// each job was charged against it.
type Allowances struct {
	mu      sync.Mutex
	left    map[string]float64
	charged map[string]charge
}

type charge struct {
	user   string
	amount float64
}

// NewAllowances starts each user with the amount given.
func NewAllowances(allowance map[string]float64) *Allowances {
	a := &Allowances{left: map[string]float64{}, charged: map[string]charge{}}
	for u, v := range allowance {
		a.left[u] = v
	}
	return a
}

func (a *Allowances) Remaining(user string) (float64, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	v, ok := a.left[user]
	return v, ok
}

func (a *Allowances) Charge(user, job string, amount float64) error {
	if amount < 0 || amount != amount {
		return fmt.Errorf("a charge of %g is not a charge", amount)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	left, limited := a.left[user]
	if prior, ok := a.charged[job]; ok && prior.user == user {
		left += prior.amount
	}
	if limited && amount > left {
		return fmt.Errorf("%s has %.2f left and the charge is %.2f", user, left, amount)
	}
	a.refund(job)
	if limited {
		a.left[user] -= amount
	}
	a.charged[job] = charge{user, amount}
	return nil
}

func (a *Allowances) Refund(job string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.refund(job)
}

func (a *Allowances) refund(job string) {
	c, ok := a.charged[job]
	if !ok {
		return
	}
	if _, limited := a.left[c.user]; limited {
		a.left[c.user] += c.amount
	}
	delete(a.charged, job)
}

func (a *Allowances) Charged(job string) float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.charged[job].amount
}
