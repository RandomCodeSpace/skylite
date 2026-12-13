//go:build ignore

// Run by perfStorage as a named file in the root module so the acceptance
// module need not depend on the Azure SDK.
package acceptance

import (
	"os"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
)

func TestCreatePerfContainer(t *testing.T) {
	// Azurite's documented default development account; the key is public and
	// only works against the emulator.
	const (
		account = "devstoreaccount1"
		key     = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==" //nolint:gosec // Azurite's public development key
	)
	cred, err := service.NewSharedKeyCredential(account, key)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewClientWithSharedKeyCredential(os.Getenv("SKYLITE_PERF_AZURITE_ENDPOINT"), cred, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateContainer(t.Context(), "perf", nil); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("SKYLITE_PERF_AZURITE_KEY_FILE"), []byte(key), 0o600); err != nil {
		t.Fatal(err)
	}
}
