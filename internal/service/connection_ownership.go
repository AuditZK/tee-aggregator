package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/encryption"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/signing"
	"go.uber.org/zap"
)

// ConnectionOwnership is how one connection stands with respect to the
// ownership a signed report attributes to its venue.
type ConnectionOwnership struct {
	Exchange  string     `json:"exchange"`
	Label     string     `json:"label"`
	Ownership string     `json:"ownership"`
	Method    string     `json:"method,omitempty"`
	ProvedAt  *time.Time `json:"proved_at,omitempty"`
	// ProofSupported says whether a wallet signature can prove this connection.
	ProofSupported bool `json:"proof_supported"`
}

// ListConnectionOwnership returns the ownership of each active connection.
func (s *ConnectionService) ListConnectionOwnership(ctx context.Context, userUID string) ([]ConnectionOwnership, error) {
	if s.repo == nil {
		return nil, ErrOwnershipUnavailable
	}
	rows, err := s.repo.ListOwnershipByUser(ctx, userUID, true)
	if err != nil {
		return nil, err
	}
	out := make([]ConnectionOwnership, 0, len(rows))
	for _, conn := range rows {
		status, method, provedAt, apiKey := s.ownershipOf(conn)
		out = append(out, ConnectionOwnership{
			Exchange:       conn.Exchange,
			Label:          conn.Label,
			Ownership:      status,
			Method:         method,
			ProvedAt:       provedAt,
			ProofSupported: status == signing.OwnershipUnproven && proofSupported(conn.Exchange, apiKey),
		})
	}
	return out, nil
}

// WalletVenueOwnership returns, for each wallet venue among the connection
// keys in scope ("exchange" or "exchange/label"), whether every connection
// behind those keys is proven, with the latest proof among them. Paused and
// disconnected rows count: their snapshots still sit in a report.
func (s *ConnectionService) WalletVenueOwnership(ctx context.Context, userUID string, scope map[string]struct{}) (map[string]string, time.Time, error) {
	if s.repo == nil {
		return nil, time.Time{}, ErrOwnershipUnavailable
	}
	conns, err := s.repo.ListOwnershipByUser(ctx, userUID, false)
	if err != nil {
		return nil, time.Time{}, err
	}
	rows := make([]ownershipRow, 0, len(conns))
	for _, conn := range conns {
		status, _, _, _ := s.ownershipOf(conn)
		rows = append(rows, ownershipRow{
			key:      snapshotConnectionKey(conn.Exchange, conn.Label),
			status:   status,
			provedAt: conn.OwnershipProvedAt,
		})
	}
	venues, latest := walletVenueOwnership(rows, scope)
	return venues, latest, nil
}

type ownershipRow struct {
	key      string
	status   string
	provedAt *time.Time
}

// walletVenueOwnership is proven for a venue only when every key of that venue
// in scope maps to at least one connection and all of them are proven. latest
// is the most recent proof stamped on any of those connections.
func walletVenueOwnership(rows []ownershipRow, scope map[string]struct{}) (map[string]string, time.Time) {
	byKey := make(map[string][]ownershipRow, len(rows))
	for _, r := range rows {
		byKey[r.key] = append(byKey[r.key], r)
	}
	out := make(map[string]string)
	var latest time.Time
	for key := range scope {
		venue, _, _ := strings.Cut(key, "/")
		if !signing.IsWalletVenue(venue) {
			continue
		}
		matches := byKey[key]
		proven := len(matches) > 0
		for _, r := range matches {
			if r.status != signing.OwnershipProven {
				proven = false
			}
			if r.provedAt != nil && r.provedAt.After(latest) {
				latest = *r.provedAt
			}
		}
		if _, seen := out[venue]; !seen {
			out[venue] = signing.OwnershipProven
		}
		if !proven {
			out[venue] = signing.OwnershipUnproven
		}
	}
	return out, latest
}

// ownershipOf decides one connection's ownership. It returns the decrypted api
// key when it had to read it, which only the credential form of Lighter needs.
func (s *ConnectionService) ownershipOf(conn *repository.ExchangeConnection) (status, method string, provedAt *time.Time, apiKey string) {
	venue := normalizeExchange(conn.Exchange)
	if !signing.IsWalletVenue(venue) {
		return signing.OwnershipCredentialed, "", nil, ""
	}
	if venue == "lighter" {
		key, err := s.trackedAccount(conn)
		if err != nil {
			if s.logger != nil {
				s.logger.Warn("connection credential unreadable; ownership read as unproven",
					zap.String("user_uid", conn.UserUID),
					zap.String("exchange", conn.Exchange),
					zap.String("label", conn.Label),
					zap.Error(err),
				)
			}
			return signing.OwnershipUnproven, "", nil, ""
		}
		apiKey = key
		if credentialProvesOwnership(venue, key) {
			return signing.OwnershipProven, OwnershipMethodCredential, nil, apiKey
		}
	}
	if conn.OwnershipProvedAt != nil && conn.OwnershipMethod != "" {
		at := conn.OwnershipProvedAt.UTC()
		return signing.OwnershipProven, conn.OwnershipMethod, &at, apiKey
	}
	return signing.OwnershipUnproven, "", nil, apiKey
}

// trackedAccount decrypts the account identifier a wallet venue connection
// holds in its api key: an address, or a Lighter token. Read-only: a legacy
// ciphertext is not rebound here, so the proof's compare-and-set still sees
// the bytes it read.
func (s *ConnectionService) trackedAccount(conn *repository.ExchangeConnection) (string, error) {
	if s.encryption == nil {
		return "", errors.New("connection service not configured")
	}
	var (
		key string
		err error
	)
	if encryption.IsBoundTS(conn.EncryptedAPIKey) {
		key, err = s.encryption.DecryptTSBound(conn.EncryptedAPIKey, encryption.ConnectionFieldAAD(conn.UserUID, conn.ID, encryption.FieldAPIKey))
	} else {
		key, err = s.decryptField(conn.EncryptedAPIKey, conn.APIKeyIV, conn.APIKeyAuthTag)
	}
	if err != nil {
		return "", fmt.Errorf("decrypt api key: %w", err)
	}
	return strings.TrimSpace(key), nil
}

func (s *ConnectionService) recordOwnershipProof(ctx context.Context, conn *repository.ExchangeConnection, method string, at time.Time) error {
	return s.repo.SetOwnershipProof(ctx, conn.ID, conn.EncryptedAPIKey, at, method)
}

func (s *ConnectionService) venueConnector(exchange, account string) (connector.Connector, error) {
	return s.factory.Create(&connector.Credentials{Exchange: exchange, APIKey: account})
}
