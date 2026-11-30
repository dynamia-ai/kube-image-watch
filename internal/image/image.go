package image

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

var (
	atDigestRe   = regexp.MustCompile(`@(sha256:[0-9a-fA-F]{64})`)
	bareDigestRe = regexp.MustCompile(`(sha256:[0-9a-fA-F]{64})`)
)

// ParsedRef represents components of a container image reference.
type ParsedRef struct {
	Raw            string
	Registry       string
	Repository     string
	FullRepository string
	ShortRepo      string
	Tag            string
	Digest         string
}

// ParseRef splits a container image reference into registry, repository, tag, and embedded sha256 digest.
func ParseRef(raw string) ParsedRef {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ParsedRef{}
	}

	res := ParsedRef{Raw: trimmed}
	withoutDigest := trimmed
	if atIdx := strings.Index(trimmed, "@"); atIdx >= 0 {
		digestPart := trimmed[atIdx+1:]
		withoutDigest = trimmed[:atIdx]
		if m := bareDigestRe.FindStringSubmatch(digestPart); len(m) == 2 {
			res.Digest = strings.ToLower(m[1])
		} else {
			res.Digest = digestPart
		}
	}

	lastSlash := strings.LastIndex(withoutDigest, "/")
	lastColon := strings.LastIndex(withoutDigest, ":")
	namePath := withoutDigest
	if lastColon > lastSlash {
		res.Tag = withoutDigest[lastColon+1:]
		namePath = withoutDigest[:lastColon]
	}

	res.FullRepository = namePath
	parts := strings.Split(namePath, "/")
	if len(parts) > 1 && isRegistryHost(parts[0]) {
		res.Registry = parts[0]
		res.Repository = strings.Join(parts[1:], "/")
	} else {
		res.Repository = namePath
	}

	repoParts := strings.Split(res.Repository, "/")
	if len(repoParts) >= 2 {
		res.ShortRepo = repoParts[len(repoParts)-2] + "/" + repoParts[len(repoParts)-1]
	} else {
		res.ShortRepo = res.Repository
	}

	return res
}

func isRegistryHost(segment string) bool {
	return segment == "localhost" || strings.Contains(segment, ".") || strings.Contains(segment, ":")
}

// ExtractDigestFromImageID extracts normalized sha256:<64hex> from Pod containerStatus.imageID.
// It prefers @(sha256:<64hex>) and falls back to bare sha256:<64hex>.
func ExtractDigestFromImageID(imageID string) string {
	s := strings.TrimSpace(imageID)
	if s == "" {
		return ""
	}
	if m := atDigestRe.FindStringSubmatch(s); len(m) == 2 {
		return strings.ToLower(m[1])
	}
	if m := bareDigestRe.FindStringSubmatch(s); len(m) == 2 {
		return strings.ToLower(m[1])
	}
	return ""
}

// ShortDigest returns the first 12 hex characters of a sha256 digest.
func ShortDigest(digest string) string {
	d := strings.TrimSpace(strings.ToLower(digest))
	d = strings.TrimPrefix(d, "sha256:")
	if len(d) > 12 {
		return d[:12]
	}
	return d
}

// ShortDigests formats a slice of digests as comma-separated 12-char short hashes.
func ShortDigests(digests []string) string {
	if len(digests) == 0 {
		return ""
	}
	parts := make([]string, 0, len(digests))
	for _, d := range digests {
		if s := ShortDigest(d); s != "" {
			parts = append(parts, s)
		}
	}
	return strings.Join(parts, ", ")
}

// FormatDisplay renders a concise or full human-readable image string with runtime digest summary.
func FormatDisplay(ref string, runtimeDigests []string, fullRepo bool) string {
	p := ParseRef(ref)
	if p.Raw == "" {
		return "-"
	}

	repo := p.ShortRepo
	if fullRepo && p.FullRepository != "" {
		repo = p.FullRepository
	}
	base := repo
	if p.Tag != "" {
		base = fmt.Sprintf("%s:%s", repo, p.Tag)
	} else if p.Digest != "" {
		base = fmt.Sprintf("%s@sha256:%s", repo, ShortDigest(p.Digest))
	}

	if len(runtimeDigests) > 0 {
		return fmt.Sprintf("%s (%s)", base, ShortDigests(runtimeDigests))
	}
	if p.Digest != "" {
		return fmt.Sprintf("%s (spec:%s)", base, ShortDigest(p.Digest))
	}
	return base
}

// FormatDiff formats old and new image references, preserving full registry/repository paths when they differ.
func FormatDiff(oldRef string, oldDigests []string, newRef string, newDigests []string) (string, string) {
	oldParsed := ParseRef(oldRef)
	newParsed := ParseRef(newRef)
	fullRepo := oldRef != "" && newRef != "" && oldParsed.FullRepository != newParsed.FullRepository
	return FormatDisplay(oldRef, oldDigests, fullRepo), FormatDisplay(newRef, newDigests, fullRepo)
}

// RedactWebhookURL masks sensitive token segments and query strings in webhook URLs for safe logging.
func RedactWebhookURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "***"
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	segments := strings.Split(u.Path, "/")
	for i := range segments {
		if i > 0 && segments[i-1] == "hook" && segments[i] != "" {
			segments[i] = "***"
			break
		}
	}
	if len(segments) > 1 && !strings.Contains(u.Path, "/hook/") {
		last := len(segments) - 1
		if segments[last] != "" {
			segments[last] = "***"
		}
	}
	u.Path = strings.Join(segments, "/")
	if u.Scheme != "" && u.Host != "" {
		return u.Scheme + "://" + u.Host + u.Path
	}
	return u.Path
}
