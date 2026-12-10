package ownership

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	MinKeyLen  = 32
	DefaultTTL = 5 * time.Minute

	Statement = "Signing proves you own this wallet for a performance report and authorises no transaction."

	nonceHexLen    = 32
	maxMessageLen  = 1024
	nonceDomainTag = "ownership-challenge-v1"
	timeLayout     = "2006-01-02T15:04:05Z"
	headerSuffix   = " wants you to sign in with your Ethereum account:"
)

var (
	ErrChallengeExpired  = errors.New("ownership challenge expired")
	ErrChallengeMismatch = errors.New("ownership challenge does not match")
	ErrBadSignature      = errors.New("invalid wallet signature")
	ErrSignerMismatch    = errors.New("signature not made by the challenged wallet")
)

type Challenge struct {
	Message   string
	IssuedAt  time.Time
	ExpiresAt time.Time
}

// Issuer keeps no state: a challenge is authenticated by its HMAC nonce alone.
type Issuer struct {
	key    []byte
	domain string
	ttl    time.Duration
}

// NewIssuer builds an Issuer. A zero ttl means DefaultTTL.
func NewIssuer(key []byte, domain string, ttl time.Duration) (*Issuer, error) {
	if len(key) < MinKeyLen {
		return nil, fmt.Errorf("challenge key must be at least %d bytes", MinKeyLen)
	}
	if !validDomain(domain) {
		return nil, errors.New("challenge domain must be a bare host[:port]")
	}
	if ttl == 0 {
		ttl = DefaultTTL
	}
	if ttl < time.Second || ttl%time.Second != 0 {
		return nil, errors.New("challenge ttl must be a positive whole number of seconds")
	}
	return &Issuer{key: append([]byte(nil), key...), domain: domain, ttl: ttl}, nil
}

func (i *Issuer) TTL() time.Duration { return i.ttl }

func (i *Issuer) Issue(userUID, connectionID, signerAddress string, now time.Time) (Challenge, error) {
	if userUID == "" || connectionID == "" {
		return Challenge{}, errors.New("user uid and connection id are required")
	}
	addr, err := NormalizeAddress(signerAddress)
	if err != nil {
		return Challenge{}, err
	}
	issuedAt := now.UTC().Truncate(time.Second)
	expiresAt := issuedAt.Add(i.ttl)
	nonce := i.nonce(userUID, connectionID, addr, issuedAt, expiresAt)
	return Challenge{
		Message:   i.render(checksum(addr), nonce, issuedAt, expiresAt),
		IssuedAt:  issuedAt,
		ExpiresAt: expiresAt,
	}, nil
}

// Verify returns the signer as lowercase 0x-hex.
func (i *Issuer) Verify(userUID, connectionID, message, signatureHex string, now time.Time) (string, error) {
	fields, err := i.parse(message)
	if err != nil {
		return "", err
	}
	if !fields.expiresAt.Equal(fields.issuedAt.Add(i.ttl)) {
		return "", ErrChallengeMismatch
	}
	want := i.nonce(userUID, connectionID, fields.address, fields.issuedAt, fields.expiresAt)
	if !hmac.Equal([]byte(want), []byte(fields.nonce)) {
		return "", ErrChallengeMismatch
	}
	// Expiry is checked after the nonce so only an authentic challenge can report ErrChallengeExpired.
	if !now.Before(fields.expiresAt) {
		return "", ErrChallengeExpired
	}
	signer, err := recoverPersonalSigner(message, signatureHex)
	if err != nil {
		return "", err
	}
	if signer != fields.address {
		return "", ErrSignerMismatch
	}
	return signer, nil
}

type challengeFields struct {
	address   string
	nonce     string
	issuedAt  time.Time
	expiresAt time.Time
}

func (i *Issuer) render(checksummedAddr, nonce string, issuedAt, expiresAt time.Time) string {
	var b strings.Builder
	b.WriteString(i.domain)
	b.WriteString(headerSuffix)
	b.WriteString("\n")
	b.WriteString(checksummedAddr)
	b.WriteString("\n\n")
	b.WriteString(Statement)
	b.WriteString("\n\nURI: https://")
	b.WriteString(i.domain)
	b.WriteString("\nVersion: 1\nChain ID: 1\nNonce: ")
	b.WriteString(nonce)
	b.WriteString("\nIssued At: ")
	b.WriteString(issuedAt.UTC().Format(timeLayout))
	b.WriteString("\nExpiration Time: ")
	b.WriteString(expiresAt.UTC().Format(timeLayout))
	return b.String()
}

// parse extracts the variable fields, then requires the input to be byte-identical to their canonical rendering.
func (i *Issuer) parse(message string) (challengeFields, error) {
	if len(message) > maxMessageLen {
		return challengeFields{}, ErrChallengeMismatch
	}
	lines := strings.Split(message, "\n")
	if len(lines) != 11 {
		return challengeFields{}, ErrChallengeMismatch
	}
	addr, err := NormalizeAddress(lines[1])
	if err != nil {
		return challengeFields{}, ErrChallengeMismatch
	}
	nonce, ok := strings.CutPrefix(lines[8], "Nonce: ")
	if !ok || !validNonce(nonce) {
		return challengeFields{}, ErrChallengeMismatch
	}
	issuedRaw, ok1 := strings.CutPrefix(lines[9], "Issued At: ")
	expiresRaw, ok2 := strings.CutPrefix(lines[10], "Expiration Time: ")
	if !ok1 || !ok2 {
		return challengeFields{}, ErrChallengeMismatch
	}
	issuedAt, err1 := time.Parse(timeLayout, issuedRaw)
	expiresAt, err2 := time.Parse(timeLayout, expiresRaw)
	if err1 != nil || err2 != nil {
		return challengeFields{}, ErrChallengeMismatch
	}
	if i.render(checksum(addr), nonce, issuedAt, expiresAt) != message {
		return challengeFields{}, ErrChallengeMismatch
	}
	return challengeFields{address: addr, nonce: nonce, issuedAt: issuedAt, expiresAt: expiresAt}, nil
}

func (i *Issuer) nonce(userUID, connectionID, lowerAddr string, issuedAt, expiresAt time.Time) string {
	mac := hmac.New(sha256.New, i.key)
	for _, field := range []string{nonceDomainTag, i.domain, userUID, connectionID, lowerAddr} {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(field)))
		mac.Write(n[:])
		mac.Write([]byte(field))
	}
	var ts [16]byte
	binary.BigEndian.PutUint64(ts[:8], uint64(issuedAt.Unix()))
	binary.BigEndian.PutUint64(ts[8:], uint64(expiresAt.Unix()))
	mac.Write(ts[:])
	return hex.EncodeToString(mac.Sum(nil))[:nonceHexLen]
}

func validNonce(s string) bool {
	if len(s) != nonceHexLen {
		return false
	}
	for j := 0; j < len(s); j++ {
		c := s[j]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func validDomain(d string) bool {
	if d == "" || len(d) > 253 {
		return false
	}
	for j := 0; j < len(d); j++ {
		c := d[j]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '-', c == ':':
		default:
			return false
		}
	}
	return true
}
