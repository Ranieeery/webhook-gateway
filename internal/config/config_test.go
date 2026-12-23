package config

import (
	"encoding/base64"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestPublicExamples(t *testing.T) {
	exampleKey := base64.StdEncoding.EncodeToString([]byte(exampleMasterKey))
	ownKey := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))
	const ownToken = "a-token-of-my-own"

	for name, tt := range map[string]struct {
		key, token string
		want       []string
	}{
		"both":  {exampleKey, exampleAdminToken, []string{"MASTER_KEY", "ADMIN_TOKEN"}},
		"key":   {exampleKey, ownToken, []string{"MASTER_KEY"}},
		"token": {ownKey, exampleAdminToken, []string{"ADMIN_TOKEN"}},
		"none":  {ownKey, ownToken, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://localhost/test")
			t.Setenv("MASTER_KEY", tt.key)
			t.Setenv("ADMIN_TOKEN", tt.token)
			c, err := Load()
			if err != nil {
				t.Fatal(err)
			}
			if got := c.PublicExamples(); !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// The warning is useless if someone changes the example only in compose.yaml.
func TestExamplesMatchCompose(t *testing.T) {
	compose, err := os.ReadFile("../../compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"${MASTER_KEY:-" + base64.StdEncoding.EncodeToString([]byte(exampleMasterKey)) + "}",
		"${ADMIN_TOKEN:-" + exampleAdminToken + "}",
	} {
		if !strings.Contains(string(compose), want) {
			t.Errorf("compose.yaml does not contain %s", want)
		}
	}
}
