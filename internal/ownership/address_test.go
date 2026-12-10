package ownership

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func TestChecksumAddressEIP55Vectors(t *testing.T) {
	vectors := []string{
		"0x52908400098527886E0F7030069857D2E4169EE7",
		"0x8617E340B3D01FA5F11F306F4090FD50E238070D",
		"0xde709f2102306220921060314715629080e2fb77",
		"0x27b1fdb04752bbc536007a920d24acb045561c26",
		"0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed",
		"0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359",
		"0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB",
		"0xD1220A0cf47c7B9Be7A2E6BA89F429762e7b9aDb",
	}
	for _, want := range vectors {
		for _, in := range []string{want, strings.ToLower(want), "0x" + strings.ToUpper(want[2:])} {
			got, err := ChecksumAddress(in)
			if err != nil {
				t.Fatalf("ChecksumAddress(%s): %v", in, err)
			}
			if got != want {
				t.Errorf("ChecksumAddress(%s) = %s, want %s", in, got, want)
			}
		}
	}
}

func TestNormalizeAddress(t *testing.T) {
	got, err := NormalizeAddress("0X5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed")
	if err != nil {
		t.Fatal(err)
	}
	if got != "0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed" {
		t.Errorf("got %s", got)
	}

	bad := []string{
		"",
		"5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed",
		"0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAe",
		"0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed00",
		"0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAeg",
		" 0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAe",
		"0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeA\x00d",
	}
	for _, in := range bad {
		if _, err := NormalizeAddress(in); !errors.Is(err, ErrInvalidAddress) {
			t.Errorf("NormalizeAddress(%q) err = %v, want ErrInvalidAddress", in, err)
		}
	}
}

func TestKeccak256EmptyVector(t *testing.T) {
	got := hex.EncodeToString(keccak256(nil))
	if got != "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470" {
		t.Errorf("keccak256(\"\") = %s", got)
	}
}

func TestPersonalSignHashVector(t *testing.T) {
	got := hex.EncodeToString(personalSignHash("Hello World"))
	if got != "a1de988600a42c4b4ab089b619297c17d53cffae5d5120d82d8a92d0bb3b78f2" {
		t.Errorf("personalSignHash(\"Hello World\") = %s", got)
	}
}
