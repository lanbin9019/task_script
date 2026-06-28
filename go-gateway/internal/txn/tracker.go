package txn

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

type TxnState int

const (
	TxnActive      TxnState = 0
	TxnCommitting  TxnState = 1
	TxnRollingBack TxnState = 2
	TxnCompleted   TxnState = 3
)

type Transaction struct {
	ID         string
	State      TxnState
	StartTime  time.Time
	Path       []string
	FenceToken uint64
	WALSeqs    []uint64
}

type TransactionTracker struct {
	mu     sync.RWMutex
	active map[string]*Transaction
	wal    *WAL
}

func NewTransactionTracker(wal *WAL) (*TransactionTracker, error) {
	t := &TransactionTracker{
		active: make(map[string]*Transaction),
		wal:    wal,
	}
	if err := t.recoverFromWAL(); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *TransactionTracker) Begin(txnID string, fenceToken uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if _, exists := t.active[txnID]; exists {
		return fmt.Errorf("transaction %s already exists", txnID)
	}

	data, _ := json.Marshal(map[string]interface{}{
		"fence_token": fenceToken,
	})

	seq, err := t.wal.Append(txnID, OpBegin, data)
	if err != nil {
		return fmt.Errorf("WAL append BEGIN: %w", err)
	}

	t.active[txnID] = &Transaction{
		ID:         txnID,
		State:      TxnActive,
		StartTime:  time.Now(),
		FenceToken: fenceToken,
		WALSeqs:    []uint64{seq},
	}
	return nil
}

func (t *TransactionTracker) RecordForward(txnID, target string, data []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	txn, exists := t.active[txnID]
	if !exists {
		return fmt.Errorf("transaction %s not found", txnID)
	}

	payload, _ := json.Marshal(map[string]interface{}{
		"target": target,
		"data":   data,
	})

	seq, err := t.wal.Append(txnID, OpForward, payload)
	if err != nil {
		return err
	}

	txn.Path = append(txn.Path, target)
	txn.WALSeqs = append(txn.WALSeqs, seq)
	return nil
}

func (t *TransactionTracker) RecordResponse(txnID string, data []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	txn, exists := t.active[txnID]
	if !exists {
		return fmt.Errorf("transaction %s not found", txnID)
	}

	seq, err := t.wal.Append(txnID, OpResponse, data)
	if err != nil {
		return err
	}

	txn.WALSeqs = append(txn.WALSeqs, seq)
	return nil
}

func (t *TransactionTracker) Commit(txnID string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	txn, exists := t.active[txnID]
	if !exists {
		return fmt.Errorf("transaction %s not found", txnID)
	}

	txn.State = TxnCommitting
	if _, err := t.wal.Append(txnID, OpCommit, nil); err != nil {
		return err
	}

	txn.State = TxnCompleted
	delete(t.active, txnID)
	return nil
}

func (t *TransactionTracker) Rollback(txnID string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	txn, exists := t.active[txnID]
	if !exists {
		return fmt.Errorf("transaction %s not found", txnID)
	}

	txn.State = TxnRollingBack
	if _, err := t.wal.Append(txnID, OpRollback, nil); err != nil {
		return err
	}

	txn.State = TxnCompleted
	delete(t.active, txnID)
	return nil
}

func (t *TransactionTracker) GetActive() []*Transaction {
	t.mu.RLock()
	defer t.mu.RUnlock()

	result := make([]*Transaction, 0, len(t.active))
	for _, txn := range t.active {
		result = append(result, txn)
	}
	return result
}

func (t *TransactionTracker) GetTransaction(txnID string) (*Transaction, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	txn, exists := t.active[txnID]
	return txn, exists
}

func (t *TransactionTracker) recoverFromWAL() error {
	recovered := make(map[string]*Transaction)

	err := t.wal.Replay(0, func(entry WALEntry) error {
		switch entry.OpType {
		case OpBegin:
			var meta map[string]interface{}
			json.Unmarshal(entry.Data, &meta)
			var fenceToken uint64
			if ft, ok := meta["fence_token"].(float64); ok {
				fenceToken = uint64(ft)
			}
			recovered[entry.TransactionID] = &Transaction{
				ID:         entry.TransactionID,
				State:      TxnActive,
				StartTime:  time.Unix(0, entry.TimestampNs),
				FenceToken: fenceToken,
				WALSeqs:    []uint64{entry.Sequence},
			}
		case OpForward:
			if txn, ok := recovered[entry.TransactionID]; ok {
				var meta map[string]interface{}
				json.Unmarshal(entry.Data, &meta)
				if target, ok := meta["target"].(string); ok {
					txn.Path = append(txn.Path, target)
				}
				txn.WALSeqs = append(txn.WALSeqs, entry.Sequence)
			}
		case OpResponse:
			if txn, ok := recovered[entry.TransactionID]; ok {
				txn.WALSeqs = append(txn.WALSeqs, entry.Sequence)
			}
		case OpCommit, OpRollback:
			delete(recovered, entry.TransactionID)
		}
		return nil
	})

	if err != nil {
		return err
	}

	t.active = recovered
	return nil
}
