package ownership

import (
	"encoding/binary"
	"encoding/hex"
)

// CREATE2 inputs of the wallet factories Polymarket deploys accounts from on
// Polygon, as its own SDK derives them.
var (
	polyProxyFactory  = mustDecodeHex("aB45c5A4B0c941a2F231C04C3f49182e1A254052")
	polyProxyInitHash = mustDecodeHex("d21df8dc65880a8606f09fe0ce3df9b8869287ab0b058be05aa9e8af6330a00b")

	polySafeFactory  = mustDecodeHex("aacFeEa03eb1561C4e67d661e40682Bd20E3541b")
	polySafeInitHash = mustDecodeHex("2bce2127ff07fb632d16c8347c4ebf501f4841168bed00d9e6ef715ddb6fcecf")

	polyDepositFactory = mustDecodeHex("00000000000Fb5C9ADea0298D729A0CB3823Cc07")
	polyDepositImpl    = mustDecodeHex("58CA52ebe0DadfdF531Cde7062e76746de4Db1eB")
	polyDepositBeacon  = mustDecodeHex("7A18EDfe055488A3128f01F563e5B479D92ffc3a")
)

// Solady LibClone ERC-1967 proxy creation code, split around the
// implementation (or beacon) address and the immutable args.
var (
	erc1967Prefix = [10]byte{0x61, 0x00, 0x3d, 0x3d, 0x81, 0x60, 0x23, 0x3d, 0x39, 0x73}
	erc1967Body   = mustDecodeHex("6009" +
		"5155f3363d3d373d3d363d7f360894a13ba1a3210667c828492db98dca3e2076" +
		"cc3735a920a3ca505d382bbc545af43d6000803e6038573d6000fd5b3d6000f3")

	erc1967BeaconPrefix = [10]byte{0x61, 0x00, 0x52, 0x3d, 0x81, 0x60, 0x23, 0x3d, 0x39, 0x73}
	erc1967BeaconBody   = mustDecodeHex("60195155f3363d3d373d3d363d602036600436635c60da" +
		"1b60e01b36527fa3f0ad74e5423aebfd80d3ef4346578335a9a72aeaee59ff6c" +
		"b3582b35133d50545afa5036515af43d6000803e604d573d6000fd5b3d6000f3")
)

// PolymarketWallets returns, lowercased, the addresses of the Polymarket
// wallets whose first owner is owner: the legacy proxy, the legacy Safe and
// both forms of the deposit wallet. It is offline address math; whether a
// wallet was deployed, or changed owner since, is not checked.
func PolymarketWallets(owner string) ([]string, error) {
	norm, err := NormalizeAddress(owner)
	if err != nil {
		return nil, err
	}
	key, err := hex.DecodeString(norm[2:])
	if err != nil {
		return nil, ErrInvalidAddress
	}
	return []string{
		polyProxyWallet(key),
		polySafeWallet(key),
		polyDepositWalletUUPS(key),
		polyDepositWalletBeacon(key),
	}, nil
}

func polyProxyWallet(owner []byte) string {
	return create2Address(polyProxyFactory, keccak256(owner), polyProxyInitHash)
}

func polySafeWallet(owner []byte) string {
	return create2Address(polySafeFactory, keccak256(word32(owner)), polySafeInitHash)
}

func polyDepositWalletUUPS(owner []byte) string {
	args := polyDepositArgs(owner)
	initHash := keccak256(cloneSizePrefix(erc1967Prefix, len(args)), polyDepositImpl, erc1967Body, args)
	return create2Address(polyDepositFactory, keccak256(args), initHash)
}

func polyDepositWalletBeacon(owner []byte) string {
	args := polyDepositArgs(owner)
	initHash := keccak256(cloneSizePrefix(erc1967BeaconPrefix, len(args)), polyDepositBeacon, erc1967BeaconBody, args)
	return create2Address(polyDepositFactory, keccak256(args), initHash)
}

// polyDepositArgs is abi.encode(factory, walletId), the wallet id being the
// owner address as a 32-byte word.
func polyDepositArgs(owner []byte) []byte {
	return append(word32(polyDepositFactory), word32(owner)...)
}

// The PUSH2 operand at bytes 1-2 is the runtime size, which grows by the args.
func cloneSizePrefix(base [10]byte, argsLen int) []byte {
	p := base
	binary.BigEndian.PutUint16(p[1:3], binary.BigEndian.Uint16(p[1:3])+uint16(argsLen))
	return p[:]
}

func create2Address(factory, salt, initCodeHash []byte) string {
	return "0x" + hex.EncodeToString(keccak256([]byte{0xff}, factory, salt, initCodeHash)[12:])
}

func word32(b []byte) []byte {
	out := make([]byte, 32)
	copy(out[32-len(b):], b)
	return out
}

func mustDecodeHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}
