// Package sigbackend selects the secp256k1 ECDSA backend go-sdk uses for
// signing and for verification, both direct (ec.Signature.Verify) and inside
// the script interpreter (OP_CHECKSIG, OP_CHECKMULTISIG).
//
//   - Go: go-sdk's built-in pure-Go path. It builds everywhere, including
//     with CGO_ENABLED=0.
//   - Native: the BSV node's libsecp256k1 through go-sdk's transaction/bdk
//     adapter. Compiled in only with the build tag bdk, cgo, and a platform
//     GoBDK ships a prebuilt library for (Linux or macOS, amd64 or arm64).
//
// Install where signatures are verified at volume (the payee agent, the
// station, the claim stand-in): bflow design 3.13. The selection is
// process-wide; make it at startup, never while verification is running.
package sigbackend

import (
	"fmt"
	"sync"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
)

// Backend names a signature backend, as the -sig-backend flag spells it.
type Backend string

const (
	// Go is go-sdk's built-in pure-Go signer and verifier.
	Go Backend = "go"
	// Native is GoBDK's libsecp256k1 (build tag bdk, cgo).
	Native Backend = "native"
)

var (
	mu      sync.Mutex
	current = Go
)

// NativeAvailable reports whether the native backend is compiled into this
// binary.
func NativeAvailable() bool { return nativeAvailable }

// Parse reads a -sig-backend flag value.
func Parse(s string) (Backend, error) {
	switch Backend(s) {
	case Go, Native:
		return Backend(s), nil
	}
	return "", fmt.Errorf("sigbackend: unknown backend %q (want %q or %q)", s, Native, Go)
}

// Install selects b. Asking for Native in a binary built without it is an
// error, never a silent fallback.
func Install(b Backend) error {
	mu.Lock()
	defer mu.Unlock()
	switch b {
	case Go:
		ec.InjectExternalSignerFn(nil)
		ec.InjectExternalVerifySignatureFn(nil)
		interpreter.InjectExternalVerifySignatureFn(nil)
	case Native:
		if !nativeAvailable {
			return fmt.Errorf("sigbackend: %q is not compiled in (build with -tags bdk and cgo)", Native)
		}
		installNative()
	default:
		return fmt.Errorf("sigbackend: unknown backend %q", b)
	}
	current = b
	return nil
}

// InstallDefault installs Native when it is compiled in and Go otherwise, and
// returns the choice.
func InstallDefault() Backend {
	b := Go
	if nativeAvailable {
		b = Native
	}
	if err := Install(b); err != nil {
		// Unreachable: b is always an available backend.
		panic(err)
	}
	return b
}

// Name reports the installed backend.
func Name() Backend {
	mu.Lock()
	defer mu.Unlock()
	return current
}
