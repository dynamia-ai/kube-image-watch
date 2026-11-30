package image_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dynamia-ai/kube-image-watch/internal/image"
)

func TestParseRefAndDigestExtraction(t *testing.T) {
	digest := "sha256:1111222233334444555566667777888899990000aaaabbbbccccddddeeeeffff"
	ref := "registry.example.com/public/example-org/gpu-scheduler:v1.2.0-rc1@" + digest

	parsed := image.ParseRef(ref)
	assert.Equal(t, "registry.example.com", parsed.Registry)
	assert.Equal(t, "public/example-org/gpu-scheduler", parsed.Repository)
	assert.Equal(t, "example-org/gpu-scheduler", parsed.ShortRepo)
	assert.Equal(t, "v1.2.0-rc1", parsed.Tag)
	assert.Equal(t, digest, parsed.Digest)

	portDigestOnly := image.ParseRef("localhost:5000/org/app@" + digest)
	assert.Equal(t, "localhost:5000", portDigestOnly.Registry)
	assert.Equal(t, "org/app", portDigestOnly.Repository)
	assert.Empty(t, portDigestOnly.Tag)
	assert.Equal(t, digest, portDigestOnly.Digest)

	assert.Equal(t, digest, image.ExtractDigestFromImageID("registry.example.com/public/example-org/gpu-scheduler@"+digest))
	assert.Equal(t, digest, image.ExtractDigestFromImageID("docker-pullable://repo@"+digest))
	assert.Equal(t, digest, image.ExtractDigestFromImageID(digest))
	assert.Empty(t, image.ExtractDigestFromImageID("sha256:short"))
	assert.Empty(t, image.ExtractDigestFromImageID(""))
}

func TestFormatDiffAndRedactWebhook(t *testing.T) {
	d1 := "sha256:aaaa111122223333444455556666777788889999aaaabbbbccccddddeeeeffff"
	d2 := "sha256:bbbb111122223333444455556666777788889999aaaabbbbccccddddeeeeffff"

	oldShort, newShort := image.FormatDiff(
		"registry.example.com/public/example-org/web-ui:v1", []string{d1},
		"registry.example.com/public/example-org/web-ui:v2", []string{d2},
	)
	assert.Equal(t, "example-org/web-ui:v1 (aaaa11112222)", oldShort)
	assert.Equal(t, "example-org/web-ui:v2 (bbbb11112222)", newShort)

	oldFull, newFull := image.FormatDiff(
		"ghcr.io/example-org/gpu-scheduler:v1", []string{d1},
		"registry.example.com/public/example-org/gpu-scheduler:v2", []string{d2},
	)
	assert.Contains(t, oldFull, "ghcr.io/example-org/gpu-scheduler:v1")
	assert.Contains(t, newFull, "registry.example.com/public/example-org/gpu-scheduler:v2")

	redacted := image.RedactWebhookURL("https://open.feishu.cn/open-apis/bot/v2/hook/secret-token-12345?foo=bar")
	require.Equal(t, "https://open.feishu.cn/open-apis/bot/v2/hook/***", redacted)
}
